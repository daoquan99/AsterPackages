using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class DispatcherConcurrencyUnitTests
{
    private sealed class CapturingLogger<T>(Action<(LogLevel Level, EventId EventId, string Message)>? onLog = null) : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var entry = (logLevel, eventId, formatter(state, exception));
            Entries.Enqueue(entry);
            onLog?.Invoke(entry);
        }
    }

    private sealed class SimpleTopology(params string[] transports) : IMessagingTopology
    {
        public string DefaultTransport => transports[0];
        public IReadOnlyList<string> Transports { get; } = transports;
        public IReadOnlyList<EndpointDefinition> Endpoints { get; } =
            [new EndpointDefinition("orders-ep", transports[0], [new MessageContractId("orders.created", 1)], null, 1, true)];
        public IReadOnlyDictionary<string, Type> EndpointConsumers { get; } = new Dictionary<string, Type>();
    }

    private sealed class SimpleBusState(bool nativeBatch = false) : IMessageBusState
    {
        public bool IsStarted { get; set; } = true;
        public IReadOnlyDictionary<string, ITransportCapabilities>? CapabilitiesByTransport { get; set; }

        public Task WhenStarted(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ITransportCapabilities GetTransportCapabilities(string transportName)
        {
            if (CapabilitiesByTransport is not null && CapabilitiesByTransport.TryGetValue(transportName, out var caps))
            {
                return caps;
            }

            return new TransportCapabilities
            {
                PublisherConfirms = true,
                MessagingSystem = nativeBatch ? "kafka" : "rabbitmq",
            };
        }

        public TransportHealth GetTransportHealth(string transportName) =>
            new(TransportHealthStatus.Healthy, "connected");
    }

    private class SingleOnlyFakeStore : IOutboxStore
    {
        public ConcurrentQueue<string> Calls { get; } = new();
        public ConcurrentQueue<(Guid Id, Guid Token, string Error)> Reschedules { get; } = new();
        public ConcurrentQueue<(Guid Id, Guid Token, string Error)> DeadLetters { get; } = new();
        public ConcurrentQueue<(Guid Id, Guid Token)> Releases { get; } = new();
        public ConcurrentQueue<(Guid Id, Guid Token)> SingleMarks { get; } = new();

        public Func<int, TimeSpan, IReadOnlyCollection<string>, CancellationToken, Task<IReadOnlyList<ClaimedOutboxDelivery>>>? OnClaim { get; set; }
        public Func<Guid, Guid, CancellationToken, Task<bool>>? OnMarkPublished { get; set; }
        public Func<Guid, Guid, TimeSpan, string, CancellationToken, Task<bool>>? OnReschedule { get; set; }
        public Func<Guid, Guid, string, CancellationToken, Task<bool>>? OnMarkDeadLettered { get; set; }
        public Func<Guid, Guid, CancellationToken, Task<bool>>? OnReleaseLease { get; set; }

        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
            int batchSize,
            TimeSpan leaseDuration,
            IReadOnlyCollection<string> transportNames,
            CancellationToken cancellationToken = default)
        {
            Calls.Enqueue("Claim");
            return OnClaim?.Invoke(batchSize, leaseDuration, transportNames, cancellationToken)
                ?? Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([]);
        }

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue($"MarkPublished:{deliveryId}");
            SingleMarks.Enqueue((deliveryId, leaseToken));
            return OnMarkPublished?.Invoke(deliveryId, leaseToken, cancellationToken) ?? Task.FromResult(true);
        }

        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue($"Reschedule:{deliveryId}");
            Reschedules.Enqueue((deliveryId, leaseToken, error));
            return OnReschedule?.Invoke(deliveryId, leaseToken, delay, error, cancellationToken) ?? Task.FromResult(true);
        }

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue($"MarkDeadLettered:{deliveryId}");
            DeadLetters.Enqueue((deliveryId, leaseToken, error));
            return OnMarkDeadLettered?.Invoke(deliveryId, leaseToken, error, cancellationToken) ?? Task.FromResult(true);
        }

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue($"ReleaseLease:{deliveryId}");
            Releases.Enqueue((deliveryId, leaseToken));
            return OnReleaseLease?.Invoke(deliveryId, leaseToken, cancellationToken) ?? Task.FromResult(true);
        }
    }

    private sealed class BatchCapableFakeStore : SingleOnlyFakeStore, IOutboxBatchStore
    {
        public ConcurrentQueue<IReadOnlyList<OutboxLeaseRef>> BatchMarks { get; } = new();
        public Func<IReadOnlyList<OutboxLeaseRef>, CancellationToken, Task<IReadOnlyList<Guid>>>? OnMarkPublishedBatch { get; set; }

        public Task<IReadOnlyList<Guid>> MarkPublishedBatch(
            IReadOnlyList<OutboxLeaseRef> deliveries,
            CancellationToken cancellationToken = default)
        {
            Calls.Enqueue($"MarkPublishedBatch:{deliveries.Count}");
            BatchMarks.Enqueue(deliveries);
            return OnMarkPublishedBatch?.Invoke(deliveries, cancellationToken)
                ?? Task.FromResult<IReadOnlyList<Guid>>([]);
        }
    }

    private sealed class FakePublisher(ConcurrentQueue<string>? calls = null) : ITransportEnvelopePublisher, ITransportEnvelopeBatchPublisher
    {
        public HashSet<string> NativeTransports { get; } = new(StringComparer.OrdinalIgnoreCase);
        public Func<string, MessageEnvelope, CancellationToken, Task<TransportPublishResult>>? OnPublish { get; set; }
        public Func<string, string, MessageEnvelope, CancellationToken, Task<TransportPublishResult>>? OnSend { get; set; }
        public Func<string, IReadOnlyList<TransportBatchItem>, CancellationToken, Task<IReadOnlyList<TransportBatchResult>>>? OnPublishBatch { get; set; }

        public bool SupportsNativeBatch(string transportName) => NativeTransports.Contains(transportName);

        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            calls?.Enqueue($"Publish:{envelope.MessageId}");
            return OnPublish?.Invoke(transportName, envelope, cancellationToken)
                ?? Task.FromResult(new TransportPublishResult(true, true));
        }

        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            calls?.Enqueue($"Send:{envelope.MessageId}");
            return OnSend?.Invoke(transportName, destination, envelope, cancellationToken)
                ?? Task.FromResult(new TransportPublishResult(true, true));
        }

        public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
            string transportName,
            IReadOnlyList<TransportBatchItem> items,
            CancellationToken cancellationToken = default)
        {
            calls?.Enqueue($"PublishBatch:{transportName}:{items.Count}");
            if (OnPublishBatch is not null)
            {
                return OnPublishBatch(transportName, items, cancellationToken);
            }

            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(
                items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray());
        }
    }

    private static ClaimedOutboxDelivery MakeDelivery(
        string messageId,
        string transport = "rmq",
        string? partitionKey = null,
        int attemptCount = 1,
        string? destination = null)
    {
        var env = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: partitionKey,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes("{\"id\":1}"));

        return new ClaimedOutboxDelivery(
            DeliveryId: Guid.NewGuid(),
            LeaseToken: Guid.NewGuid(),
            AttemptCount: attemptCount,
            TransportName: transport,
            Destination: destination ?? $"{OutboxDestinations.PublishPrefix}orders.created/v1",
            RoutingKey: partitionKey,
            Envelope: env);
    }

    [Fact]
    public async Task Dispatcher_Concurrency1_IdenticalCallSequenceToBaseline()
    {
        var store = new BatchCapableFakeStore();
        var pub = new FakePublisher(store.Calls);
        pub.NativeTransports.Add("rmq");
        var deliveries = new[]
        {
            MakeDelivery("m1"),
            MakeDelivery("m2"),
            MakeDelivery("m3"),
        };
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        // Verify 7-param R10-17.1 ctor remains usable.
        var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 1 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(3, processed);
        Assert.Empty(store.BatchMarks);

        string[] expected =
        [
            "Claim",
            "Publish:m1",
            $"MarkPublished:{deliveries[0].DeliveryId}",
            "Publish:m2",
            $"MarkPublished:{deliveries[1].DeliveryId}",
            "Publish:m3",
            $"MarkPublished:{deliveries[2].DeliveryId}",
        ];
        Assert.Equal(expected, store.Calls.ToArray());
    }

    [Fact]
    public async Task Dispatcher_ConcurrencyN_NeverExceedsN_InFlight()
    {
        var store = new BatchCapableFakeStore();
        var deliveries = Enumerable.Range(0, 8).Select(i => MakeDelivery($"m{i}", partitionKey: $"k{i}")).ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var inFlight = 0;
        var peakInFlight = 0;
        var firstWaveFull = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var pub = new FakePublisher
        {
            OnPublish = async (_, _, _) =>
            {
                var current = Interlocked.Increment(ref inFlight);
                UpdateMax(ref peakInFlight, current);
                if (current == 3)
                {
                    firstWaveFull.TrySetResult();
                }

                await gate.Task.ConfigureAwait(false);
                Interlocked.Decrement(ref inFlight);
                return new TransportPublishResult(true, true);
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 3 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var runTask = dispatcher.RunOnceAsync(CancellationToken.None);
        await firstWaveFull.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(3, peakInFlight);

        gate.SetResult();
        var processed = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(8, processed);
        Assert.Equal(3, peakInFlight);
    }

    [Fact]
    public async Task Dispatcher_SamePartitionKey_ClaimOrderPreserved()
    {
        var store = new BatchCapableFakeStore();
        var deliveries = Enumerable.Range(0, 5).Select(i => MakeDelivery($"ord-{i}", partitionKey: "pk-same")).ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var started = new List<Guid>();
        var active = 0;
        var overlapDetected = false;
        var hooks = new OutboxDispatcherTestHooks
        {
            OnItemStarted = id =>
            {
                lock (started)
                {
                    started.Add(id);
                }
            },
        };

        var pub = new FakePublisher
        {
            OnPublish = async (_, _, _) =>
            {
                if (Interlocked.Increment(ref active) > 1)
                {
                    overlapDetected = true;
                }

                await Task.Yield();
                Interlocked.Decrement(ref active);
                return new TransportPublishResult(true, true);
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider(),
            hooks);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(5, processed);
        Assert.False(overlapDetected);
        Assert.Equal(deliveries.Select(d => d.DeliveryId).ToArray(), started.ToArray());
    }

    [Fact]
    public async Task Dispatcher_SamePartitionKey_FailureMidLane_RestReleased()
    {
        var store = new BatchCapableFakeStore();
        var d0 = MakeDelivery("a-0", partitionKey: "key-A");
        var d1 = MakeDelivery("a-1", partitionKey: "key-A");
        var d2 = MakeDelivery("a-2", partitionKey: "key-A");
        var d3 = MakeDelivery("a-3", partitionKey: "key-A");
        var other = MakeDelivery("b-0", partitionKey: "key-B");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1, d2, d3, other]);

        var publishedIds = new ConcurrentQueue<string>();
        var pub = new FakePublisher
        {
            OnPublish = (_, env, _) =>
            {
                publishedIds.Enqueue(env.MessageId);
                return Task.FromResult(env.MessageId == "a-1"
                    ? new TransportPublishResult(true, false, "unroutable")
                    : new TransportPublishResult(true, true));
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(3, processed); // d0 (published), d1 (rescheduled), other (published); d2/d3 released.

        var sent = publishedIds.ToArray();
        Assert.Contains("a-0", sent);
        Assert.Contains("a-1", sent);
        Assert.Contains("b-0", sent);
        Assert.DoesNotContain("a-2", sent);
        Assert.DoesNotContain("a-3", sent);

        var markedIds = store.BatchMarks.SelectMany(b => b).Select(r => r.DeliveryId).ToArray();
        Assert.Contains(d0.DeliveryId, markedIds);
        Assert.Contains(other.DeliveryId, markedIds);
        Assert.DoesNotContain(d1.DeliveryId, markedIds);
        Assert.DoesNotContain(d2.DeliveryId, markedIds);
        Assert.DoesNotContain(d3.DeliveryId, markedIds);

        Assert.Equal(d1.DeliveryId, Assert.Single(store.Reschedules).Id);
        Assert.Equal(new[] { d2.DeliveryId, d3.DeliveryId }.OrderBy(g => g), store.Releases.Select(r => r.Id).OrderBy(g => g));
    }

    [Fact]
    public async Task Dispatcher_NoBatchStore_ConcurrencyIgnored_Warns3063()
    {
        var store = new SingleOnlyFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        var deliveries = Enumerable.Range(0, 4).Select(i => MakeDelivery($"nb-{i}", partitionKey: $"k{i}")).ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var inFlight = 0;
        var peak = 0;
        var pub = new FakePublisher
        {
            OnPublish = async (_, _, _) =>
            {
                var c = Interlocked.Increment(ref inFlight);
                UpdateMax(ref peak, c);
                await Task.Yield();
                Interlocked.Decrement(ref inFlight);
                return new TransportPublishResult(true, true);
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            logger,
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(4, processed);
        Assert.Equal(1, peak);
        Assert.Equal(4, store.SingleMarks.Count);
        var warn = Assert.Single(logger.Entries, e => e.EventId.Id == 3063);
        Assert.Equal(LogLevel.Warning, warn.Level);
    }

    [Fact]
    public async Task Dispatcher_SafetyMargin_MaxOf1sOr10Percent_ElapsedFromBeforeClaim()
    {
        // Case 1: LeaseDuration = 8s -> 10% = 0.8s -> safetyMargin = max(1s, 0.8s) = 1s -> budget cutoff = 7s.
        // PublishTimeout = 2s -> Claim consumes 5.1s -> elapsed + 2s = 7.1s >= 7s -> item 0 must NOT start.
        var tp1 = new FakeTimeProvider();
        var store1 = new BatchCapableFakeStore();
        var d1 = MakeDelivery("sm-1", partitionKey: "k1");
        store1.OnClaim = (_, _, _, _) =>
        {
            tp1.Advance(TimeSpan.FromMilliseconds(5100));
            return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d1]);
        };
        var started1 = false;
        var pub1 = new FakePublisher { OnPublish = (_, _, _) => { started1 = true; return Task.FromResult(new TransportPublishResult(true, true)); } };
        using var disp1 = new OutboxDispatcher(
            store1,
            pub1,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(8),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 2,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            tp1);

        var p1 = await disp1.RunOnceAsync(CancellationToken.None);
        Assert.Equal(0, p1);
        Assert.False(started1);
        Assert.Equal(d1.DeliveryId, Assert.Single(store1.Releases).Id);

        // Case 2: LeaseDuration = 30s -> 10% = 3s (> 1s) -> cutoff = 27s. PublishTimeout = 5s -> threshold = 22s.
        // Claim consumes 21.5s -> item 0 starts; advancing 0.6s during item 0 puts elapsed = 22.1s -> item 1 skipped and released!
        var tp2 = new FakeTimeProvider();
        var store2 = new BatchCapableFakeStore();
        var items = new[] { MakeDelivery("sm-a", partitionKey: "k1"), MakeDelivery("sm-b", partitionKey: "k1") };
        store2.OnClaim = (_, _, _, _) =>
        {
            tp2.Advance(TimeSpan.FromMilliseconds(21_500));
            return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(items);
        };
        var pub2 = new FakePublisher
        {
            OnPublish = (_, env, _) =>
            {
                tp2.Advance(TimeSpan.FromMilliseconds(600));
                return Task.FromResult(new TransportPublishResult(true, true));
            },
        };
        using var disp2 = new OutboxDispatcher(
            store2,
            pub2,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 2,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            tp2);

        var p2 = await disp2.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, p2);
        Assert.Equal(items[1].DeliveryId, Assert.Single(store2.Releases).Id);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_ChunksSequentialPerTransport()
    {
        // 1a. Native batch chunk size is NOT capped by MaxPublishConcurrency (10 items with C=3 => [10]).
        var storeSmall = new BatchCapableFakeStore();
        var kafka10 = Enumerable.Range(0, 10).Select(i => MakeDelivery($"kfs-{i}", transport: "kafka")).ToArray();
        storeSmall.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(kafka10);

        var smallChunks = new List<int>();
        var pubSmall = new FakePublisher();
        pubSmall.NativeTransports.Add("kafka");
        pubSmall.OnPublishBatch = (_, items, _) =>
        {
            lock (smallChunks)
            {
                smallChunks.Add(items.Count);
            }

            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(
                items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray());
        };

        using (var dSmall = new OutboxDispatcher(
            storeSmall,
            pubSmall,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 3 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider()))
        {
            var processedSmall = await dSmall.RunOnceAsync(CancellationToken.None);
            Assert.Equal(10, processedSmall);
            Assert.Equal([10], smallChunks);
        }

        // 1b. Same transport chunks strictly sequentially up to TransportBatch.MaxItems => [1000, 1000, 5].
        var store1 = new BatchCapableFakeStore();
        var total = (TransportBatch.MaxItems * 2) + 5;
        var kafkaMany = Enumerable.Range(0, total).Select(i => MakeDelivery($"kf-{i}", transport: "kafka")).ToArray();
        store1.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(kafkaMany);

        var kafkaChunks = new List<int>();
        var kafkaActive = 0;
        var kafkaOverlap = false;
        var pub1 = new FakePublisher();
        pub1.NativeTransports.Add("kafka");
        pub1.OnPublishBatch = async (_, items, _) =>
        {
            if (Interlocked.Increment(ref kafkaActive) > 1)
            {
                kafkaOverlap = true;
            }

            lock (kafkaChunks)
            {
                kafkaChunks.Add(items.Count);
            }

            await Task.Yield();
            Interlocked.Decrement(ref kafkaActive);
            return items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray();
        };

        using (var d1 = new OutboxDispatcher(
            store1,
            pub1,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 3 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider()))
        {
            var processed1 = await d1.RunOnceAsync(CancellationToken.None);
            Assert.Equal(total, processed1);
            Assert.False(kafkaOverlap);
            Assert.Equal([TransportBatch.MaxItems, TransportBatch.MaxItems, 5], kafkaChunks);
        }

        // 2. Different transports execute their batch chunks concurrently when permits allow (C = 4: 2 + 2 = 4).
        var store2 = new BatchCapableFakeStore();
        var kafka2 = Enumerable.Range(0, 2).Select(i => MakeDelivery($"k2-{i}", transport: "kafka")).ToArray();
        var redis2 = Enumerable.Range(0, 2).Select(i => MakeDelivery($"r2-{i}", transport: "redis")).ToArray();
        store2.OnClaim = (_, _, _, _) =>
            Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(kafka2.Concat(redis2).ToArray());

        var kafkaEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var redisRanWhileKafkaBlocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowKafkaFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var pub2 = new FakePublisher();
        pub2.NativeTransports.Add("kafka");
        pub2.NativeTransports.Add("redis");
        pub2.OnPublishBatch = async (transport, items, _) =>
        {
            if (transport == "kafka")
            {
                kafkaEntered.TrySetResult();
                await allowKafkaFinish.Task.ConfigureAwait(false);
            }
            else if (transport == "redis")
            {
                redisRanWhileKafkaBlocked.TrySetResult();
            }

            return items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray();
        };

        using var d2 = new OutboxDispatcher(
            store2,
            pub2,
            new SimpleTopology("kafka", "redis"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var runTask = d2.RunOnceAsync(CancellationToken.None);
        await kafkaEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await redisRanWhileKafkaBlocked.Task.WaitAsync(TimeSpan.FromSeconds(5));
        allowKafkaFinish.SetResult();

        var processed2 = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(4, processed2);
    }

    [Fact]
    public async Task Dispatcher_LeaseBudget_NoStartAfterDeadline_RemainingReleased()
    {
        var tp = new FakeTimeProvider();
        var store = new BatchCapableFakeStore();
        var d0 = MakeDelivery("lb-0", partitionKey: "k0");
        var d1 = MakeDelivery("lb-1", partitionKey: "k0");
        var d2 = MakeDelivery("lb-2", partitionKey: "k1");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1, d2]);

        var started = new List<string>();
        var pub = new FakePublisher
        {
            OnPublish = (_, env, _) =>
            {
                lock (started)
                {
                    started.Add(env.MessageId);
                }

                // Exhaust lease budget for subsequent starts once lb-0 finishes.
                tp.Advance(TimeSpan.FromSeconds(18));
                return Task.FromResult(new TransportPublishResult(true, true));
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(10),
                MaxPublishConcurrency = 1,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            tp);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, processed);
        Assert.Single(started);
        Assert.Equal(2, store.Releases.Count);
    }

    [Fact]
    public async Task Dispatcher_TransportUnavailable_StopsNewWork_ReleasesUnstarted()
    {
        var store = new BatchCapableFakeStore();
        var d0 = MakeDelivery("tu-0", partitionKey: "k0");
        var d1 = MakeDelivery("tu-1", partitionKey: "k1");
        var d2 = MakeDelivery("tu-2", partitionKey: "k2");
        var d3 = MakeDelivery("tu-3", partitionKey: "k3");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1, d2, d3]);

        var d1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowD1Finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transportUnavailableLogged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var startedIds = new ConcurrentQueue<string>();

        var pub = new FakePublisher
        {
            OnPublish = async (_, env, _) =>
            {
                startedIds.Enqueue(env.MessageId);
                if (env.MessageId == "tu-0")
                {
                    await d1Started.Task.ConfigureAwait(false);
                    throw new TransportUnavailableException("broker lost");
                }

                if (env.MessageId == "tu-1")
                {
                    d1Started.TrySetResult();
                    await allowD1Finish.Task.ConfigureAwait(false);
                }

                return new TransportPublishResult(true, true);
            },
        };

        var logger = new CapturingLogger<OutboxDispatcher>(entry =>
        {
            if (entry.EventId.Id == 2006)
            {
                transportUnavailableLogged.TrySetResult();
            }
        });

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            logger,
            new FakeTimeProvider());

        var runTask = dispatcher.RunOnceAsync(CancellationToken.None);
        // Wait until tu-0 has thrown TransportUnavailableException and the dispatcher set halt (logged 2006) while tu-1 is still in-flight.
        await transportUnavailableLogged.Task.WaitAsync(TimeSpan.FromSeconds(5));
        allowD1Finish.SetResult();

        var processed = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(dispatcher.LastRunHitTransportUnavailable);
        Assert.DoesNotContain("tu-2", startedIds);
        Assert.DoesNotContain("tu-3", startedIds);
        Assert.Empty(store.Reschedules);
        Assert.Empty(store.DeadLetters);
        Assert.Equal(3, store.Releases.Count); // tu-0 + unstarted tu-2, tu-3
        Assert.Equal(1, processed); // tu-1 succeeded
    }

    public static IEnumerable<object[]> OutcomeTableCases()
    {
        yield return ["confirmed_routed", 1, "published"];
        yield return ["unroutable", 1, "rescheduled"];
        yield return ["not_confirmed", 1, "rescheduled"];
        yield return ["argument_exception", 1, "dead_lettered"];
        yield return ["rejected_exception", 1, "dead_lettered"];
        yield return ["transport_unavailable", 1, "released"];
        yield return ["publish_timeout", 1, "released"];
        yield return ["other_exception", 1, "rescheduled"];
        yield return ["confirmed_routed", 4, "published"];
        yield return ["unroutable", 4, "rescheduled"];
        yield return ["not_confirmed", 4, "rescheduled"];
        yield return ["argument_exception", 4, "dead_lettered"];
        yield return ["rejected_exception", 4, "dead_lettered"];
        yield return ["transport_unavailable", 4, "released"];
        yield return ["publish_timeout", 4, "released"];
        yield return ["other_exception", 4, "rescheduled"];
    }

    [Theory]
    [MemberData(nameof(OutcomeTableCases))]
    public async Task Dispatcher_PerItemOutcome_MatchesSequentialTable(string scenario, int concurrency, string expectedOutcome)
    {
        var tp = new FakeTimeProvider();
        var store = new BatchCapableFakeStore();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var metrics = new ConcurrentQueue<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (ReferenceEquals(inst.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
        {
            if (inst.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var t in tags)
                {
                    if (t.Key == "outcome")
                    {
                        metrics.Enqueue((string)t.Value!);
                    }
                }
            }
        });
        listener.Start();

        var delivery = MakeDelivery("row-" + scenario, partitionKey: "pk");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([delivery]);

        var pub = new FakePublisher
        {
            OnPublish = (_, _, ct) => scenario switch
            {
                "confirmed_routed" => Task.FromResult(new TransportPublishResult(true, true)),
                "unroutable" => Task.FromResult(new TransportPublishResult(true, false, "no route")),
                "not_confirmed" => Task.FromResult(new TransportPublishResult(false, true, "nack")),
                "argument_exception" => throw new ArgumentException("bad arg"),
                "rejected_exception" => throw new MessageRejectedException("rejected"),
                "transport_unavailable" => throw new TransportUnavailableException("down"),
                "publish_timeout" => Task.Run(async () =>
                {
                    tp.Advance(TimeSpan.FromSeconds(10));
                    ct.ThrowIfCancellationRequested();
                    return new TransportPublishResult(true, true);
                }),
                "other_exception" => throw new FormatException("unexpected format"),
                _ => throw new InvalidOperationException(),
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = concurrency }),
            new CapturingLogger<OutboxDispatcher>(),
            tp,
            telemetry: telemetry);

        await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(expectedOutcome, Assert.Single(metrics));
        if (expectedOutcome != "published")
        {
            Assert.Empty(store.BatchMarks);
            Assert.Empty(store.SingleMarks);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_PerItemOutcome_MixedBatch_OnlySucceededMarked(int concurrency)
    {
        var store = new BatchCapableFakeStore();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (ReferenceEquals(inst.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
        {
            if (inst.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var t in tags)
                {
                    if (t.Key == "outcome")
                    {
                        outcomes.Enqueue((string)t.Value!);
                    }
                }
            }
        });
        listener.Start();

        var dOk1 = MakeDelivery("mix-ok-1", partitionKey: "k0");
        var dUnroutable = MakeDelivery("mix-unroutable", partitionKey: "k1");
        var dArg = MakeDelivery("mix-arg", partitionKey: "k2");
        var dOk2 = MakeDelivery("mix-ok-2", partitionKey: "k3");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([dOk1, dUnroutable, dArg, dOk2]);

        var pub = new FakePublisher
        {
            OnPublish = (_, env, _) => env.MessageId switch
            {
                "mix-unroutable" => Task.FromResult(new TransportPublishResult(true, false, "no route")),
                "mix-arg" => throw new ArgumentException("bad envelope"),
                _ => Task.FromResult(new TransportPublishResult(true, true)),
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = concurrency }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(4, processed);

        if (concurrency == 1)
        {
            Assert.Empty(store.BatchMarks);
            var singleMarked = store.SingleMarks.Select(m => m.Id).ToHashSet();
            Assert.Equal([dOk1.DeliveryId, dOk2.DeliveryId], singleMarked);
        }
        else
        {
            Assert.Empty(store.SingleMarks);
            var batchMarked = store.BatchMarks.SelectMany(b => b).Select(r => r.DeliveryId).ToHashSet();
            Assert.Equal([dOk1.DeliveryId, dOk2.DeliveryId], batchMarked);
            Assert.DoesNotContain(dUnroutable.DeliveryId, batchMarked);
            Assert.DoesNotContain(dArg.DeliveryId, batchMarked);
        }

        Assert.Equal(dUnroutable.DeliveryId, Assert.Single(store.Reschedules).Id);
        Assert.Equal(dArg.DeliveryId, Assert.Single(store.DeadLetters).Id);
        Assert.Equal(2, outcomes.Count(o => o == "published"));
        Assert.Equal(1, outcomes.Count(o => o == "rescheduled"));
        Assert.Equal(1, outcomes.Count(o => o == "dead_lettered"));
    }

    [Fact]
    public async Task Dispatcher_BatchMarkLost_RecordsLeaseLostOnlyForLost()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (ReferenceEquals(inst.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
        {
            if (inst.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var t in tags)
                {
                    if (t.Key == "outcome")
                    {
                        outcomes.Enqueue((string)t.Value!);
                    }
                }
            }
        });
        listener.Start();

        var d0 = MakeDelivery("ml-0", partitionKey: "k0");
        var d1 = MakeDelivery("ml-1", partitionKey: "k1");
        var d2 = MakeDelivery("ml-2", partitionKey: "k2");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1, d2]);
        store.OnMarkPublishedBatch = (_, _) => Task.FromResult<IReadOnlyList<Guid>>([d1.DeliveryId]);

        using var dispatcher = new OutboxDispatcher(
            store,
            new FakePublisher(),
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 3 }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(3, processed);
        Assert.Empty(store.Reschedules);

        Assert.Equal(2, outcomes.Count(o => o == "published"));
        Assert.Equal(1, outcomes.Count(o => o == "lease_lost"));

        var warn3062 = Assert.Single(logger.Entries, e => e.EventId.Id == 3062);
        Assert.Equal(LogLevel.Warning, warn3062.Level);
    }

    [Fact]
    public async Task Dispatcher_BatchMarkThrows_NoReschedule_RecordsCompletionFailed()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var d0 = MakeDelivery("bt-0", partitionKey: "k0");
        var d1 = MakeDelivery("bt-1", partitionKey: "k1");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1]);
        store.OnMarkPublishedBatch = (_, _) => throw new InvalidOperationException("ASTER-SECRET-SENTINEL sql timeout");

        using var dispatcher = new OutboxDispatcher(
            store,
            new FakePublisher(),
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(2, processed);
        Assert.Empty(store.Reschedules);
        Assert.Empty(store.DeadLetters);
        Assert.Equal(["completion_failed", "completion_failed"], outcomes.ToArray());

        var warn3061 = Assert.Single(logger.Entries, e => e.EventId.Id == 3061);
        Assert.Equal(LogLevel.Warning, warn3061.Level);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", warn3061.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_Stop_InFlightCompleted_MarksFlushed_UnstartedReleased()
    {
        var store = new BatchCapableFakeStore();
        var d0 = MakeDelivery("st-0", partitionKey: "k0");
        var d1 = MakeDelivery("st-1", partitionKey: "k1");
        var d2 = MakeDelivery("st-2", partitionKey: "k2");
        var d3 = MakeDelivery("st-3", partitionKey: "k3");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1, d2, d3]);

        var twoStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var startedCount = 0;
        var startedIds = new ConcurrentQueue<string>();

        var pub = new FakePublisher
        {
            OnPublish = async (_, env, _) =>
            {
                startedIds.Enqueue(env.MessageId);
                if (Interlocked.Increment(ref startedCount) == 2)
                {
                    twoStarted.TrySetResult();
                }

                await finishInFlight.Task.ConfigureAwait(false);
                return new TransportPublishResult(true, true);
            },
        };

        using var stopCts = new CancellationTokenSource();
        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var runTask = dispatcher.RunOnceAsync(stopCts.Token);
        await twoStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        stopCts.Cancel();
        finishInFlight.SetResult();

        var processed = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(2, processed);
        Assert.Equal(2, startedIds.Count);
        Assert.Equal(2, store.BatchMarks.SelectMany(b => b).Count());
        Assert.Equal(2, store.Releases.Count);
    }

    [Fact]
    public async Task Dispatcher_NoBatchStore_FallsBackToSingleMark()
    {
        var store = new SingleOnlyFakeStore();
        var d0 = MakeDelivery("sb-0");
        var d1 = MakeDelivery("sb-1");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1]);

        using var dispatcher = new OutboxDispatcher(
            store,
            new FakePublisher(),
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(2, processed);
        Assert.Equal(2, store.SingleMarks.Count);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    [InlineData(257)]
    public void Options_MaxPublishConcurrency_OutOfRange_Throws(int invalidConcurrency)
    {
        var opts = new OutboxDispatcherOptions { MaxPublishConcurrency = invalidConcurrency };
        Assert.Throws<MessagingConfigurationException>(() => OutboxDispatcher.ValidateOptions(opts));
    }

    [Fact]
    public async Task Dispatcher_StartupWithConcurrencyGt1_LogsInfo3060_AndNativeBatchRecordsHistogram()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var batchSizes = new ConcurrentQueue<(int Value, IReadOnlyDictionary<string, object?> Tags)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (ReferenceEquals(inst.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<int>((inst, value, tags, _) =>
        {
            if (inst.Name == "aster.messaging.publish.batch_size")
            {
                var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var t in tags)
                {
                    dict[t.Key] = t.Value;
                }

                batchSizes.Enqueue((value, dict));
            }
        });
        listener.Start();

        var sentBatch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var served = 0;
        store.OnClaim = (_, _, _, _) =>
        {
            if (Interlocked.Increment(ref served) == 1)
            {
                return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(
                    [MakeDelivery("h-0", transport: "kafka"), MakeDelivery("h-1", transport: "kafka"), MakeDelivery("h-2", transport: "kafka")]);
            }

            sentBatch.TrySetResult();
            return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([]);
        };

        var pub = new FakePublisher();
        pub.NativeTransports.Add("kafka");

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                MaxPublishConcurrency = 4,
                PollInterval = TimeSpan.FromMilliseconds(10),
                StatisticsInterval = TimeSpan.Zero,
            }),
            logger,
            TimeProvider.System,
            telemetry: telemetry);

        await dispatcher.StartAsync(CancellationToken.None);
        await sentBatch.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await dispatcher.StopAsync(CancellationToken.None);

        var info3060 = Assert.Single(logger.Entries, e => e.EventId.Id == 3060);
        Assert.Equal(LogLevel.Information, info3060.Level);

        var hist = Assert.Single(batchSizes);
        Assert.Equal(3, hist.Value);
        Assert.Equal("dispatch", hist.Tags["messaging.operation.name"]);
        Assert.Equal("kafka", hist.Tags["aster.transport.name"]);
        Assert.Equal("kafka", hist.Tags["messaging.system"]);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_OneItemExceedsTransportMaxHeaders_DeadLettersOnlyInvalid_PublishesRest()
    {
        var store = new BatchCapableFakeStore();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (ReferenceEquals(inst.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
        {
            if (inst.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var t in tags)
                {
                    if (t.Key == "outcome")
                    {
                        outcomes.Enqueue((string)t.Value!);
                    }
                }
            }
        });
        listener.Start();

        LimitedHeaderNativeTransport? transport = null;
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddAsterMessaging(m =>
                {
                    m.AddTransport<LimitedHeaderNativeTransport>("limited-kafka", t => transport = t);
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var deliveries = Enumerable.Range(0, 8)
                .Select(i =>
                {
                    var d = MakeDelivery($"hdr-{i}", transport: "limited-kafka");
                    if (i == 3)
                    {
                        var tooManyHeaders = new Dictionary<string, string>(StringComparer.Ordinal);
                        for (var h = 0; h < 5; h++)
                        {
                            tooManyHeaders[$"h-{h}"] = "v";
                        }

                        d = d with { Envelope = d.Envelope with { Headers = tooManyHeaders } };
                    }

                    return d;
                })
                .ToArray();

            store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

            var runtimePublisher = host.Services.GetRequiredService<ITransportEnvelopePublisher>();
            var topology = host.Services.GetRequiredService<IMessagingTopology>();
            var busState = host.Services.GetRequiredService<IMessageBusState>();

            using var dispatcher = new OutboxDispatcher(
                store,
                runtimePublisher,
                topology,
                busState,
                Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 8 }),
                new CapturingLogger<OutboxDispatcher>(),
                new FakeTimeProvider(),
                telemetry: telemetry);

            var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
            Assert.Equal(8, processed);

            Assert.Equal(deliveries[3].DeliveryId, Assert.Single(store.DeadLetters).Id);
            Assert.Empty(store.Reschedules);
            Assert.Empty(store.Releases);

            var marked = store.BatchMarks.SelectMany(b => b).Select(r => r.DeliveryId).ToHashSet();
            Assert.Equal(7, marked.Count);
            Assert.DoesNotContain(deliveries[3].DeliveryId, marked);
            for (var i = 0; i < 8; i++)
            {
                if (i != 3)
                {
                    Assert.Contains(deliveries[i].DeliveryId, marked);
                }
            }

            Assert.Equal(7, outcomes.Count(o => o == "published"));
            Assert.Equal(1, outcomes.Count(o => o == "dead_lettered"));
            var sent = Assert.Single(transport!.Batches);
            Assert.Equal(7, sent.Count);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    // Note: Reschedule/DeadLetter errors in key-lane/native-batch are isolated per item (EventId 3068) rather than
    // faulting the worker loop; unhandled faults inside BeforeMarkPublished still halt sibling workers and release unstarted items.
    [Fact]
    public async Task Dispatcher_WorkerFaultInBeforeMark_HaltsOtherWorkers_ReleasesUnstarted()
    {
        var store = new BatchCapableFakeStore();
        var d0 = MakeDelivery("wf-0", partitionKey: "k0");
        var d1 = MakeDelivery("wf-1", partitionKey: "k1");
        var d2 = MakeDelivery("wf-2", partitionKey: "k2");
        var d3 = MakeDelivery("wf-3", partitionKey: "k3");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1, d2, d3]);

        var d1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var beforeMarkThrowing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowD1Finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var haltCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        CancellationTokenRegistration haltReg = default;
        var publishedIds = new ConcurrentQueue<string>();

        var pub = new FakePublisher
        {
            OnPublish = async (_, env, _) =>
            {
                publishedIds.Enqueue(env.MessageId);
                if (env.MessageId == "wf-1")
                {
                    d1Started.TrySetResult();
                    await allowD1Finish.Task.ConfigureAwait(false);
                }

                return new TransportPublishResult(true, true);
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider(),
            testHooks: new OutboxDispatcherTestHooks
            {
                BeforePermitAcquire = (delivery, haltCt) =>
                {
                    if (delivery.DeliveryId == d0.DeliveryId)
                    {
                        haltReg = haltCt.Register(
                            static state => ((TaskCompletionSource)state!).TrySetResult(),
                            haltCancelled);
                    }

                    return Task.CompletedTask;
                },
            })
        {
            BeforeMarkPublished = async (delivery, _) =>
            {
                if (delivery.DeliveryId == d0.DeliveryId)
                {
                    await d1Started.Task.ConfigureAwait(false);
                    beforeMarkThrowing.TrySetResult();
                    throw new InvalidOperationException("ASTER-SECRET-SENTINEL store failure");
                }
            },
        };

        try
        {
            var runTask = dispatcher.RunOnceAsync(CancellationToken.None);
            await beforeMarkThrowing.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // Wait deterministically until worker fault catch cancels HaltCts before d1 returns its permit.
            await haltCancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
            allowD1Finish.SetResult();

            await Assert.ThrowsAsync<InvalidOperationException>(() => runTask.WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.DoesNotContain("wf-2", publishedIds);
            Assert.DoesNotContain("wf-3", publishedIds);
            Assert.Equal(
                new[] { d2.DeliveryId, d3.DeliveryId }.OrderBy(g => g),
                store.Releases.Select(r => r.Id).OrderBy(g => g));
        }
        finally
        {
            allowD1Finish.TrySetResult();
            haltReg.Dispose();
        }
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_OutcomeLoopThrows_DisposesRemainingActivityScopes()
    {
        var store = new BatchCapableFakeStore();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var startedCount = 0;
        var stoppedCount = 0;

        using var activityListener = new ActivityListener
        {
            ShouldListenTo = src => ReferenceEquals(src, telemetry.Source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = _ => Interlocked.Increment(ref startedCount),
            ActivityStopped = _ => Interlocked.Increment(ref stoppedCount),
        };
        ActivitySource.AddActivityListener(activityListener);

        var deliveries = new[]
        {
            MakeDelivery("sc-0", transport: "kafka"),
            MakeDelivery("sc-1", transport: "kafka"),
            MakeDelivery("sc-2", transport: "kafka"),
        };
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var pub = new FakePublisher();
        pub.NativeTransports.Add("kafka");
        pub.OnPublishBatch = (_, items, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable")),
            new TransportBatchResult(new TransportPublishResult(true, true)),
            new TransportBatchResult(new TransportPublishResult(true, true)),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider(),
            telemetry: telemetry);

        dispatcher.BeforeMarkPublished = (delivery, _) =>
        {
            if (delivery.DeliveryId == deliveries[1].DeliveryId)
            {
                throw new InvalidOperationException("outcome loop failed on item 1");
            }

            return Task.CompletedTask;
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.RunOnceAsync(CancellationToken.None));

        Assert.Equal(3, startedCount);
        Assert.Equal(3, stoppedCount);
        Assert.Null(Activity.Current);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_ResultCountMismatch_ReleasesChunkWithoutAttemptPenalty_LogsWarning()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        var deliveries = Enumerable.Range(0, 3)
            .Select(i => MakeDelivery($"mm-{i}", transport: "kafka"))
            .ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var pub = new FakePublisher();
        pub.NativeTransports.Add("kafka");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, true)),
            new TransportBatchResult(new TransportPublishResult(true, true)),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            logger,
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(0, processed);
        Assert.True(dispatcher.LastRunHitTransportUnavailable);
        Assert.Empty(store.DeadLetters);
        Assert.Empty(store.Reschedules);
        Assert.Empty(store.BatchMarks);
        Assert.Equal(deliveries.Select(d => d.DeliveryId).OrderBy(g => g), store.Releases.Select(r => r.Id).OrderBy(g => g));

        var warn = Assert.Single(logger.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3064);
        Assert.Contains("3", warn.Message, StringComparison.Ordinal);
        Assert.Contains("2", warn.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_NullElementInResults_ReleasesNullWithoutPenalty_MarksConfirmed()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        var deliveries = new[]
        {
            MakeDelivery("nb-ok-0", transport: "kafka"),
            MakeDelivery("nb-null-1", transport: "kafka"),
            MakeDelivery("nb-ok-2", transport: "kafka"),
        };
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var pub = new FakePublisher();
        pub.NativeTransports.Add("kafka");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, true)),
            null!,
            new TransportBatchResult(new TransportPublishResult(true, true)),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            logger,
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(2, processed);
        Assert.True(dispatcher.LastRunHitTransportUnavailable);
        Assert.Empty(store.DeadLetters);
        Assert.Empty(store.Reschedules);

        var markedIds = store.BatchMarks.SelectMany(b => b).Select(r => r.DeliveryId).ToHashSet();
        Assert.Equal([deliveries[0].DeliveryId, deliveries[2].DeliveryId], markedIds);
        Assert.Equal(deliveries[1].DeliveryId, Assert.Single(store.Releases).Id);

        var warn2006 = Assert.Single(logger.Entries, e => e.EventId.Id == 2006);
        Assert.Equal(LogLevel.Warning, warn2006.Level);
        Assert.Contains("1 lease(s)", warn2006.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_MultipleUnavailableInChunk_Logs2006OncePerChunkWithCount()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        var total = TransportBatch.MaxItems + 2;
        var deliveries = Enumerable.Range(0, total)
            .Select(i => MakeDelivery($"nu-{i}", transport: "kafka"))
            .ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var batchCalls = 0;
        var pub = new FakePublisher();
        pub.NativeTransports.Add("kafka");
        pub.OnPublishBatch = (_, items, _) =>
        {
            Interlocked.Increment(ref batchCalls);
            Assert.Equal(TransportBatch.MaxItems, items.Count);
            var results = new TransportBatchResult[items.Count];
            results[0] = new TransportBatchResult(new TransportPublishResult(true, true));
            results[1] = new TransportBatchResult(new TransportUnavailableException("down-1"));
            results[2] = new TransportBatchResult(new MessageRejectedException("bad-2"));
            results[3] = new TransportBatchResult(new TransportUnavailableException("down-3"));
            results[4] = new TransportBatchResult(new TransportUnavailableException("down-4"));
            for (var i = 5; i < results.Length; i++)
            {
                results[i] = new TransportBatchResult(new TransportPublishResult(true, true));
            }

            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(results);
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 5 }),
            logger,
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(1, batchCalls);
        Assert.Equal(TransportBatch.MaxItems - 3, processed); // 996 published + index 2 dead-lettered; 3 unavailable released
        Assert.True(dispatcher.LastRunHitTransportUnavailable);
        var markedIds = store.BatchMarks.SelectMany(b => b).Select(r => r.DeliveryId).ToHashSet();
        Assert.Equal(TransportBatch.MaxItems - 4, markedIds.Count);
        Assert.Contains(deliveries[0].DeliveryId, markedIds);
        Assert.Equal(deliveries[2].DeliveryId, Assert.Single(store.DeadLetters).Id);
        Assert.Empty(store.Reschedules);

        var expectedReleased = new[]
        {
            deliveries[1].DeliveryId,
            deliveries[3].DeliveryId,
            deliveries[4].DeliveryId,
            deliveries[TransportBatch.MaxItems].DeliveryId,
            deliveries[TransportBatch.MaxItems + 1].DeliveryId,
        }.OrderBy(static g => g);
        Assert.Equal(expectedReleased, store.Releases.Select(r => r.Id).OrderBy(static g => g));

        var warn2006 = Assert.Single(logger.Entries, e => e.EventId.Id == 2006);
        Assert.Equal(LogLevel.Warning, warn2006.Level);
        Assert.Contains("5 lease(s)", warn2006.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_MultiKey_InterleavedClaimOrderPreserved_PerKey()
    {
        var store = new BatchCapableFakeStore();
        var deliveries = new List<ClaimedOutboxDelivery>(16);
        for (var i = 0; i < 8; i++)
        {
            deliveries.Add(MakeDelivery($"A-{i}", partitionKey: "A"));
            deliveries.Add(MakeDelivery($"B-{i}", partitionKey: "B"));
        }

        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var rng = new Random(20261201);
        var rngGate = new object();
        var publishedPerKey = new ConcurrentDictionary<string, List<string>>(StringComparer.Ordinal);
        var activePerKey = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var keyOverlap = false;

        var pub = new FakePublisher
        {
            OnPublish = async (_, env, ct) =>
            {
                var key = env.PartitionKey!;
                if (activePerKey.AddOrUpdate(key, 1, static (_, c) => c + 1) > 1)
                {
                    keyOverlap = true;
                }

                int delayMs;
                lock (rngGate)
                {
                    delayMs = rng.Next(1, 15);
                }

                await Task.Delay(delayMs, ct).ConfigureAwait(false);

                var list = publishedPerKey.GetOrAdd(key, static _ => []);
                lock (list)
                {
                    list.Add(env.MessageId);
                }

                activePerKey.AddOrUpdate(key, 0, static (_, c) => c - 1);
                return new TransportPublishResult(true, true);
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(16, processed);
        Assert.False(keyOverlap);
        Assert.Equal(Enumerable.Range(0, 8).Select(i => $"A-{i}").ToArray(), publishedPerKey["A"].ToArray());
        Assert.Equal(Enumerable.Range(0, 8).Select(i => $"B-{i}").ToArray(), publishedPerKey["B"].ToArray());
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_MultipleTransports_GlobalInFlightNeverExceedsC()
    {
        var store = new BatchCapableFakeStore();
        var claimed = new[]
        {
            MakeDelivery("t1-0", transport: "t1"),
            MakeDelivery("t1-1", transport: "t1"),
            MakeDelivery("t2-0", transport: "t2"),
            MakeDelivery("t2-1", transport: "t2"),
            MakeDelivery("t3-0", transport: "t3"),
            MakeDelivery("t3-1", transport: "t3"),
            MakeDelivery("t4-0", transport: "t4"),
            MakeDelivery("t4-1", transport: "t4"),
        };
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(claimed);

        var inFlight = 0;
        var peakInFlight = 0;
        var twoTransportsConcurrent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.NativeTransports.Add("t2");
        pub.NativeTransports.Add("t3");
        pub.NativeTransports.Add("t4");
        pub.OnPublishBatch = async (_, items, _) =>
        {
            var current = Interlocked.Add(ref inFlight, items.Count);
            UpdateMax(ref peakInFlight, current);
            if (current >= 4)
            {
                twoTransportsConcurrent.TrySetResult();
            }

            await releaseHold.Task.ConfigureAwait(false);
            Interlocked.Add(ref inFlight, -items.Count);
            return items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray();
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1", "t2", "t3", "t4"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var runTask = dispatcher.RunOnceAsync(CancellationToken.None);
        await twoTransportsConcurrent.Task.WaitAsync(TimeSpan.FromSeconds(5));
        releaseHold.SetResult();

        var processed = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(8, processed);
        Assert.Equal(4, peakInFlight);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_PartitionKeyOrdering_PreservedBeyondConcurrencyLimit()
    {
        var store = new BatchCapableFakeStore();
        const int totalPerKey = 260;
        var keys = new[] { "k0", "k1", "k2", "k3" };
        var deliveries = new List<ClaimedOutboxDelivery>(totalPerKey * keys.Length);
        for (var i = 0; i < totalPerKey; i++)
        {
            foreach (var key in keys)
            {
                deliveries.Add(MakeDelivery($"{key}-{i}", transport: "kafka", partitionKey: key));
            }
        }

        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var chunks = new List<int>();
        var publishedPerKey = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var key in keys)
        {
            publishedPerKey[key] = [];
        }

        var pub = new FakePublisher();
        pub.NativeTransports.Add("kafka");
        pub.OnPublishBatch = (_, items, _) =>
        {
            lock (chunks)
            {
                chunks.Add(items.Count);
            }

            foreach (var item in items)
            {
                var pk = item.Envelope.PartitionKey!;
                lock (publishedPerKey)
                {
                    publishedPerKey[pk].Add(item.Envelope.MessageId);
                }
            }

            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(
                items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray());
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(deliveries.Count, processed);
        Assert.Equal([TransportBatch.MaxItems, deliveries.Count - TransportBatch.MaxItems], chunks);
        foreach (var key in keys)
        {
            Assert.Equal(
                Enumerable.Range(0, totalPerKey).Select(i => $"{key}-{i}").ToArray(),
                publishedPerKey[key]);
        }
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_MidChunkFailure_ReleasesSubsequentSameKeyAcrossChunks()
    {
        var store = new BatchCapableFakeStore();
        var deliveries = new List<ClaimedOutboxDelivery>(TransportBatch.MaxItems + 4);
        for (var i = 0; i < TransportBatch.MaxItems; i++)
        {
            var pk = i == 500 ? "key-fail" : i % 2 == 0 ? "key-ok" : null;
            deliveries.Add(MakeDelivery($"c1-{i}", transport: "kafka", partitionKey: pk));
        }

        var laterFail0 = MakeDelivery("c2-fail-0", transport: "kafka", partitionKey: "key-fail");
        var laterOk = MakeDelivery("c2-ok", transport: "kafka", partitionKey: "key-ok");
        var laterFail1 = MakeDelivery("c2-fail-1", transport: "kafka", partitionKey: "key-fail");
        var laterNull = MakeDelivery("c2-null", transport: "kafka", partitionKey: null);
        deliveries.AddRange([laterFail0, laterOk, laterFail1, laterNull]);

        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var chunkSizes = new List<int>();
        var publishedIds = new List<string>();
        var pub = new FakePublisher();
        pub.NativeTransports.Add("kafka");
        pub.OnPublishBatch = (_, items, _) =>
        {
            lock (chunkSizes)
            {
                chunkSizes.Add(items.Count);
            }

            var results = new TransportBatchResult[items.Count];
            for (var i = 0; i < items.Count; i++)
            {
                var id = items[i].Envelope.MessageId;
                if (id == "c1-500")
                {
                    results[i] = new TransportBatchResult(new MessageRejectedException("poison-mid-chunk"));
                }
                else
                {
                    lock (publishedIds)
                    {
                        publishedIds.Add(id);
                    }

                    results[i] = new TransportBatchResult(new TransportPublishResult(true, true));
                }
            }

            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(results);
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("kafka"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        // Chunk 1 = 1000 items (c1-500 dead-lettered); Chunk 2 = only c2-ok & c2-null (both key-fail items skipped & released).
        Assert.Equal([TransportBatch.MaxItems, 2], chunkSizes);
        Assert.Equal(TransportBatch.MaxItems + 2, processed);
        Assert.Equal(deliveries[500].DeliveryId, Assert.Single(store.DeadLetters).Id);
        Assert.Equal(
            new[] { laterFail0.DeliveryId, laterFail1.DeliveryId }.OrderBy(static g => g),
            store.Releases.Select(r => r.Id).OrderBy(static g => g));
        Assert.DoesNotContain("c2-fail-0", publishedIds);
        Assert.DoesNotContain("c2-fail-1", publishedIds);
        Assert.Contains("c2-ok", publishedIds);
        Assert.Contains("c2-null", publishedIds);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_ReleasesPermitsBeforeBatchMarkFlush_OtherTransportDoesNotStall()
    {
        var store = new BatchCapableFakeStore();
        var claimed = new List<ClaimedOutboxDelivery>(104);
        for (var i = 0; i < 100; i++)
        {
            claimed.Add(MakeDelivery($"t1-{i}", transport: "t1"));
        }

        for (var i = 0; i < 4; i++)
        {
            claimed.Add(MakeDelivery($"t2-{i}", transport: "t2", partitionKey: "t2-lane"));
        }

        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(claimed);

        var t1MarkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowT1MarkFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var t2AllPublishedDuringMarkFlush = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var t1MarkExited = 0;
        var t2PublishedCount = 0;

        store.OnMarkPublishedBatch = async (refs, ct) =>
        {
            if (refs.Count == 100)
            {
                t1MarkEntered.TrySetResult();
                await allowT1MarkFinish.Task.WaitAsync(ct).ConfigureAwait(false);
                Volatile.Write(ref t1MarkExited, 1);
            }

            return [];
        };

        var hooks = new OutboxDispatcherTestHooks
        {
            BeforePermitAcquire = async (delivery, ct) =>
            {
                if (string.Equals(delivery.TransportName, "t2", StringComparison.Ordinal))
                {
                    // Deterministically hold t2 before permit acquisition until t1 is blocked inside MarkPublishedBatch.
                    await t1MarkEntered.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            },
        };

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublish = (_, _, _) =>
        {
            Assert.True(t1MarkEntered.Task.IsCompleted);
            Assert.Equal(0, Volatile.Read(ref t1MarkExited));
            if (Interlocked.Increment(ref t2PublishedCount) == 4)
            {
                t2AllPublishedDuringMarkFlush.TrySetResult();
            }

            return Task.FromResult(new TransportPublishResult(true, true));
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1", "t2"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 2,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider(),
            testHooks: hooks);

        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await t2AllPublishedDuringMarkFlush.Task.WaitAsync(cts.Token);
        Assert.Equal(0, Volatile.Read(ref t1MarkExited));

        allowT1MarkFinish.TrySetResult();
        var processed = await runTask.WaitAsync(cts.Token);

        Assert.Equal(104, processed);
        Assert.Equal(4, Volatile.Read(ref t2PublishedCount));
    }

    [Fact]
    public async Task Dispatcher_KeyLane_ReleasesPermitBeforeBatchMarkFlush_OtherLaneDoesNotStall()
    {
        var store = new BatchCapableFakeStore();
        var claimed = new List<ClaimedOutboxDelivery>(102);
        for (var i = 0; i < 100; i++)
        {
            claimed.Add(MakeDelivery($"k1-{i}", transport: "t1", partitionKey: "k1"));
        }

        // Second lane on t1 holds the remaining permit while k1 enters MarkPublishedBatch(100),
        // so "other" on t2 can acquire a permit only if k1 released its permit before ExecuteBatchMarkFlushAsync.
        claimed.Add(MakeDelivery("k2-hold", transport: "t1", partitionKey: "k2"));
        claimed.Add(MakeDelivery("other-0", transport: "t2", partitionKey: "other"));

        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(claimed);

        var k2HoldingPermit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var k1MarkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var otherPublishedDuringMarkFlush = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowK1MarkFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var k1MarkExited = 0;

        store.OnMarkPublishedBatch = async (refs, ct) =>
        {
            if (refs.Count == 100)
            {
                k1MarkEntered.TrySetResult();
                await allowK1MarkFinish.Task.WaitAsync(ct).ConfigureAwait(false);
                Volatile.Write(ref k1MarkExited, 1);
            }

            return [];
        };

        var hooks = new OutboxDispatcherTestHooks
        {
            BeforePermitAcquire = async (delivery, ct) =>
            {
                if (string.Equals(delivery.TransportName, "t2", StringComparison.Ordinal))
                {
                    await k1MarkEntered.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                else if (string.Equals(delivery.Envelope.PartitionKey, "k1", StringComparison.Ordinal)
                    && delivery.Envelope.MessageId == "k1-0")
                {
                    // Ensure k2 already acquired and holds one of the two permits before k1 starts.
                    await k2HoldingPermit.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            },
        };

        var pub = new FakePublisher
        {
            OnPublish = async (_, env, ct) =>
            {
                if (env.MessageId == "k2-hold")
                {
                    k2HoldingPermit.TrySetResult();
                    await otherPublishedDuringMarkFlush.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                else if (env.MessageId == "other-0")
                {
                    Assert.True(k1MarkEntered.Task.IsCompleted);
                    Assert.Equal(0, Volatile.Read(ref k1MarkExited));
                    otherPublishedDuringMarkFlush.TrySetResult();
                }

                return new TransportPublishResult(true, true);
            },
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1", "t2"),
            new SimpleBusState(nativeBatch: false),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 2,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider(),
            testHooks: hooks);

        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await otherPublishedDuringMarkFlush.Task.WaitAsync(cts.Token);
        Assert.Equal(0, Volatile.Read(ref k1MarkExited));

        allowK1MarkFinish.TrySetResult();
        var processed = await runTask.WaitAsync(cts.Token);

        Assert.Equal(102, processed);
        Assert.True(otherPublishedDuringMarkFlush.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_PendingFlushPreservedWhenLaterItemThrows()
    {
        var store = new BatchCapableFakeStore();
        // 101 items on native-batch transport: 0..99 succeed and pop PendingFlush(100) out of MarkBuffer,
        // item 100 crashes BeforeMarkPublished. Popped batch 0..99 MUST still be flushed cleanly!
        var deliveries = Enumerable.Range(0, 101)
            .Select(i => MakeDelivery($"pf-{i}", transport: "t1"))
            .ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, items, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
            items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray());

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        dispatcher.BeforeMarkPublished = (delivery, _) =>
        {
            if (delivery.DeliveryId == deliveries[100].DeliveryId)
            {
                throw new InvalidOperationException("Simulated crash on item 100");
            }

            return Task.CompletedTask;
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.RunOnceAsync(CancellationToken.None));

        var marked = store.BatchMarks.SelectMany(b => b).Select(r => r.DeliveryId).ToHashSet();
        Assert.Equal(100, marked.Count);
        for (var i = 0; i < 100; i++)
        {
            Assert.Contains(deliveries[i].DeliveryId, marked);
        }

        Assert.DoesNotContain(deliveries[100].DeliveryId, marked);
    }

    [Fact]
    public async Task Dispatcher_RescheduleSlow_DoesNotHoldPublishPermits()
    {
        var store = new BatchCapableFakeStore();
        var t1Items = new[]
        {
            MakeDelivery("slow-rs-0", transport: "t1"),
            MakeDelivery("slow-rs-1", transport: "t1"),
        };
        var t2Items = Enumerable.Range(0, 2)
            .Select(i => MakeDelivery($"t2-ok-{i}", transport: "t2", partitionKey: $"p{i}"))
            .ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([.. t1Items, .. t2Items]);

        var t1RescheduleEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowRescheduleFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var t2BothPublished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var t2PublishedCount = 0;

        store.OnReschedule = async (_, _, _, _, ct) =>
        {
            t1RescheduleEntered.TrySetResult();
            await allowRescheduleFinish.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            return true;
        };

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, items, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
            items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, false, "unroutable"))).ToArray());
        pub.OnPublish = (_, _, _) =>
        {
            if (Interlocked.Increment(ref t2PublishedCount) == 2)
            {
                t2BothPublished.TrySetResult();
            }

            return Task.FromResult(new TransportPublishResult(true, true));
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1", "t2"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                // t1 acquires all 2 permits for its native batch; if it held them during slow Reschedule, t2 would stall.
                MaxPublishConcurrency = 2,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await t1RescheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await t2BothPublished.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(2, Volatile.Read(ref t2PublishedCount));

        allowRescheduleFinish.TrySetResult();
        var processed = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(4, processed);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_PublishBatchThrowsRejectedException_DeadLettersChunkAfterReleasingPermits()
    {
        var store = new BatchCapableFakeStore();
        var deliveries = Enumerable.Range(0, 3)
            .Select(i => MakeDelivery($"batch-rej-{i}", transport: "t1"))
            .ToArray();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(deliveries);

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => throw new MessageRejectedException("bad schema");

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(3, processed);
        Assert.Equal(3, store.DeadLetters.Count);
        Assert.Empty(store.Reschedules);
        Assert.Empty(store.Releases);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_DeferredFailurePreservesAttemptAccountingWhenLaterItemThrows()
    {
        var store = new BatchCapableFakeStore();
        var failedItem = MakeDelivery("df-fail-0", transport: "t1", attemptCount: 1);
        var throwingItem = MakeDelivery("df-throw-1", transport: "t1", attemptCount: 1);
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([failedItem, throwingItem]);

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable")),
            new TransportBatchResult(new TransportPublishResult(true, true)),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        dispatcher.BeforeMarkPublished = (delivery, _) =>
        {
            if (delivery.DeliveryId == throwingItem.DeliveryId)
            {
                throw new InvalidOperationException("Simulated crash on item 1");
            }

            return Task.CompletedTask;
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.RunOnceAsync(CancellationToken.None));

        var rescheduled = Assert.Single(store.Reschedules);
        Assert.Equal(failedItem.DeliveryId, rescheduled.Id);
        Assert.DoesNotContain(store.Releases, r => r.Id == failedItem.DeliveryId);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_MultipleDeferredFailures_DoNotReleaseLeaseWhenRescheduleThrows()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var fail0 = MakeDelivery("df-multi-0", transport: "t1", attemptCount: 1);
        var fail1 = MakeDelivery("df-multi-1", transport: "t1", attemptCount: 1);
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([fail0, fail1]);
        store.OnReschedule = (_, _, _, _, _) => throw new InvalidOperationException("ASTER-SECRET-SENTINEL simulated DB error during Reschedule");

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-0")),
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-1")),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        // Neither failed delivery should fall back to ReleaseLease (which decrements AttemptCount);
        // their leases remain held until expiry so AttemptCount preserves the attempted failure.
        Assert.Equal(2, processed);
        Assert.Empty(store.Releases);
        Assert.Equal(["completion_failed", "completion_failed"], outcomes.ToArray());
        var logs = logger.Entries.Where(e => e.EventId.Id == 3068).ToArray();
        Assert.Equal(2, logs.Length);
        Assert.All(logs, entry =>
        {
            Assert.Equal(LogLevel.Warning, entry.Level);
            Assert.Contains("InvalidOperationException", entry.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("ASTER-SECRET-SENTINEL", entry.Message, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_FailingReschedule_LogsSafeWarning_AndContinuesFlushingRemainingFailures()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var fail0 = MakeDelivery("df-cont-0", transport: "t1", attemptCount: 1);
        var fail1 = MakeDelivery("df-cont-1", transport: "t1", attemptCount: 1);
        var fail2 = MakeDelivery("df-cont-2", transport: "t1", attemptCount: 1);
        var succeededReschedules = new ConcurrentQueue<Guid>();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([fail0, fail1, fail2]);
        store.OnReschedule = (id, _, _, _, _) =>
        {
            if (id == fail0.DeliveryId)
            {
                throw new InvalidOperationException("ASTER-SECRET-SENTINEL reschedule error on first item");
            }

            succeededReschedules.Enqueue(id);
            return Task.FromResult(true);
        };

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-0")),
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-1")),
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-2")),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(3, processed);
        Assert.Equal([fail0.DeliveryId, fail1.DeliveryId, fail2.DeliveryId], store.Reschedules.Select(r => r.Id).ToArray());
        Assert.Equal([fail1.DeliveryId, fail2.DeliveryId], succeededReschedules.ToArray());
        Assert.Empty(store.Releases);
        Assert.Equal(["completion_failed", "rescheduled", "rescheduled"], outcomes.ToArray());
        var warn = Assert.Single(logger.Entries, e => e.EventId.Id == 3068);
        Assert.Equal(LogLevel.Warning, warn.Level);
        Assert.Contains("InvalidOperationException", warn.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", warn.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_FinallyFailureFlushThrows_DoesNotMaskOriginalException()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var fail0 = MakeDelivery("df-mask-0", transport: "t1", attemptCount: 1);
        var throwingItem = MakeDelivery("df-mask-1", transport: "t1", attemptCount: 1);
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([fail0, throwingItem]);
        store.OnReschedule = (_, _, _, _, _) => throw new TimeoutException("ASTER-SECRET-SENTINEL reschedule timeout in finally");

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable")),
            new TransportBatchResult(new TransportPublishResult(true, true)),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        dispatcher.BeforeMarkPublished = (delivery, _) =>
        {
            if (delivery.DeliveryId == throwingItem.DeliveryId)
            {
                throw new InvalidOperationException("Original crash in outcome loop");
            }

            return Task.CompletedTask;
        };

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.RunOnceAsync(CancellationToken.None));
        Assert.Equal("Original crash in outcome loop", thrown.Message);
        Assert.Empty(store.Releases);
        Assert.Equal(["completion_failed"], outcomes.ToArray());
        var warn = Assert.Single(logger.Entries, e => e.EventId.Id == 3068);
        Assert.Equal(LogLevel.Warning, warn.Level);
        Assert.Contains("TimeoutException", warn.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", warn.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_HostShutdownMidFailureFlush_StopsRemainingFlushesWithoutRelease()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var fail0 = MakeDelivery("df-stop-0", transport: "t1", attemptCount: 1);
        var fail1 = MakeDelivery("df-stop-1", transport: "t1", attemptCount: 1);
        var fail2 = MakeDelivery("df-stop-2", transport: "t1", attemptCount: 1);
        using var hostCts = new CancellationTokenSource();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([fail0, fail1, fail2]);
        store.OnReschedule = (id, _, _, _, _) =>
        {
            if (id == fail0.DeliveryId)
            {
                hostCts.Cancel();
            }

            return Task.FromResult(true);
        };

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-0")),
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-1")),
            new TransportBatchResult(new TransportPublishResult(true, false, "unroutable-2")),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(hostCts.Token).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(3, processed);
        Assert.Equal([fail0.DeliveryId], store.Reschedules.Select(r => r.Id).ToArray());
        Assert.Empty(store.Releases);
        Assert.Equal(["rescheduled"], outcomes.ToArray());
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 3068);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_HostShutdownOceDuringFailureFlush_IsNotSwallowed()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var fail0 = MakeDelivery("df-oce-0", transport: "t1", attemptCount: 1);
        using var hostCts = new CancellationTokenSource();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([fail0]);
        store.OnReschedule = (_, _, _, _, _) =>
        {
            hostCts.Cancel();
            throw new OperationCanceledException(hostCts.Token);
        };

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
            [new TransportBatchResult(new TransportPublishResult(true, false, "unroutable"))]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            dispatcher.RunOnceAsync(hostCts.Token).WaitAsync(TimeSpan.FromSeconds(5)));

        Assert.Empty(store.Releases);
        Assert.Empty(outcomes);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 3068);
    }

    [Fact]
    public async Task Dispatcher_NativeBatch_DeadLetterLeaseLostVsThrow_DistinguishesLeaseLostFromCompletionFailed()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var lostDlq = MakeDelivery("dlq-lost", transport: "t1", attemptCount: 1);
        var threwDlq = MakeDelivery("dlq-threw", transport: "t1", attemptCount: 1);
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([lostDlq, threwDlq]);
        store.OnMarkDeadLettered = (id, _, _, _) =>
        {
            if (id == lostDlq.DeliveryId)
            {
                return Task.FromResult(false);
            }

            throw new InvalidOperationException("ASTER-SECRET-SENTINEL dead-letter SQL failure");
        };

        var pub = new FakePublisher();
        pub.NativeTransports.Add("t1");
        pub.OnPublishBatch = (_, _, _) => Task.FromResult<IReadOnlyList<TransportBatchResult>>(
        [
            new TransportBatchResult(new MessageRejectedException("bad-0")),
            new TransportBatchResult(new MessageRejectedException("bad-1")),
        ]);

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("t1"),
            new SimpleBusState(nativeBatch: true),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, processed);
        Assert.Empty(store.Releases);
        Assert.Equal(["lease_lost", "completion_failed"], outcomes.ToArray());
        Assert.Single(logger.Entries, e => e.EventId.Id == 2001);
        var warn3068 = Assert.Single(logger.Entries, e => e.EventId.Id == 3068);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", warn3068.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_BeforeBatchMarkThrows_RecordsCompletionFailed()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var d0 = MakeDelivery("bbm-0", partitionKey: "k0");
        var d1 = MakeDelivery("bbm-1", partitionKey: "k1");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([d0, d1]);

        using var dispatcher = new OutboxDispatcher(
            store,
            new FakePublisher(),
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            logger,
            new FakeTimeProvider(),
            testHooks: new OutboxDispatcherTestHooks
            {
                BeforeBatchMark = _ => throw new InvalidOperationException("ASTER-SECRET-SENTINEL hook error"),
            },
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(2, processed);
        Assert.Equal(["completion_failed", "completion_failed"], outcomes.ToArray());
        Assert.Single(logger.Entries, e => e.EventId.Id == 3061);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_ReleaseLeaseLeaseLostVsThrow_DistinguishesLeaseLostFromCompletionFailed(int concurrency)
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        // Foreign transports go straight to ReleaseSingleSafeAsync without publishing.
        var lostRelease = MakeDelivery("rel-lost", transport: "foreign-a");
        var threwRelease = MakeDelivery("rel-threw", transport: "foreign-b");
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([lostRelease, threwRelease]);
        store.OnReleaseLease = (id, _, _) =>
        {
            if (id == lostRelease.DeliveryId)
            {
                return Task.FromResult(false);
            }

            throw new TimeoutException("ASTER-SECRET-SENTINEL release timeout");
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            new FakePublisher(),
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = concurrency }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(0, processed);
        Assert.Equal(["lease_lost", "completion_failed"], outcomes.ToArray());
        Assert.Single(logger.Entries, e => e.EventId.Id == 2001);
        var warn2008 = Assert.Single(logger.Entries, e => e.EventId.Id == 2008);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", warn2008.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_KeyLane_FailingReschedule_Logs3068_EmitsCompletionFailed_AndContinuesOtherLanes()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var failK0 = MakeDelivery("kl-fail-0", transport: "rmq", partitionKey: "k0", attemptCount: 1);
        var trailingK0 = MakeDelivery("kl-trailing-0", transport: "rmq", partitionKey: "k0", attemptCount: 1);
        var okK1 = MakeDelivery("kl-ok-1", transport: "rmq", partitionKey: "k1", attemptCount: 1);
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([failK0, trailingK0, okK1]);
        store.OnReschedule = (id, _, _, _, _) =>
        {
            if (id == failK0.DeliveryId)
            {
                throw new InvalidOperationException("ASTER-SECRET-SENTINEL key-lane reschedule error");
            }

            return Task.FromResult(true);
        };

        var publishedIds = new ConcurrentQueue<string>();
        var pub = new FakePublisher
        {
            OnPublish = (_, env, _) =>
            {
                publishedIds.Enqueue(env.MessageId);
                if (env.MessageId == "kl-fail-0")
                {
                    return Task.FromResult(new TransportPublishResult(true, false, "unroutable"));
                }

                return Task.FromResult(new TransportPublishResult(true, true));
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 2,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        // failK0 stays leased (ItemStates=1, not released); trailingK0 is released cleanly; okK1 publishes.
        Assert.Equal(2, processed);
        Assert.DoesNotContain("kl-trailing-0", publishedIds);
        Assert.Contains("kl-ok-1", publishedIds);
        var released = Assert.Single(store.Releases);
        Assert.Equal(trailingK0.DeliveryId, released.Id);
        Assert.Equal(3, outcomes.Count);
        Assert.Equal(1, outcomes.Count(static o => o == "completion_failed"));
        Assert.Equal(1, outcomes.Count(static o => o == "published"));
        Assert.Equal(1, outcomes.Count(static o => o == "released"));
        Assert.DoesNotContain("lease_lost", outcomes);
        var warn3068 = Assert.Single(logger.Entries, e => e.EventId.Id == 3068);
        Assert.Equal(LogLevel.Warning, warn3068.Level);
        Assert.Contains("InvalidOperationException", warn3068.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", warn3068.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_KeyLane_MultipleLanesDeferredFailures_DoNotReleaseLeasesWhenRescheduleOrDeadLetterThrows()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var failReschedule = MakeDelivery("kl-multi-0", transport: "rmq", partitionKey: "k0", attemptCount: 1);
        var failDeadLetter = MakeDelivery("kl-multi-1", transport: "rmq", partitionKey: "k1", attemptCount: 1);
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([failReschedule, failDeadLetter]);
        store.OnReschedule = (_, _, _, _, _) => throw new InvalidOperationException("ASTER-SECRET-SENTINEL reschedule fail");
        store.OnMarkDeadLettered = (_, _, _, _) => throw new TimeoutException("ASTER-SECRET-SENTINEL deadletter fail");

        var pub = new FakePublisher
        {
            OnPublish = (_, env, _) =>
            {
                if (env.MessageId == "kl-multi-0")
                {
                    return Task.FromResult(new TransportPublishResult(true, false, "unroutable"));
                }

                throw new MessageRejectedException("rejected");
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 4,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, processed);
        Assert.Empty(store.Releases);
        Assert.Equal(["completion_failed", "completion_failed"], outcomes.ToArray());
        var logs = logger.Entries.Where(e => e.EventId.Id == 3068).ToArray();
        Assert.Equal(2, logs.Length);
        Assert.All(logs, entry =>
        {
            Assert.Equal(LogLevel.Warning, entry.Level);
            Assert.DoesNotContain("ASTER-SECRET-SENTINEL", entry.Message, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task Dispatcher_KeyLane_DeadLetterLeaseLostVsThrow_DistinguishesLeaseLostFromCompletionFailed()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var lostDlq = MakeDelivery("kl-dlq-lost", transport: "rmq", partitionKey: "k0", attemptCount: 1);
        var threwDlq = MakeDelivery("kl-dlq-threw", transport: "rmq", partitionKey: "k1", attemptCount: 1);
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([lostDlq, threwDlq]);
        store.OnMarkDeadLettered = (id, _, _, _) =>
        {
            if (id == lostDlq.DeliveryId)
            {
                return Task.FromResult(false);
            }

            throw new InvalidOperationException("ASTER-SECRET-SENTINEL key-lane dlq error");
        };

        var pub = new FakePublisher
        {
            OnPublish = (_, _, _) => throw new MessageRejectedException("rejected"),
        };

        // Run with concurrency > 1 to hit RunKeyLaneAsync.
        using var concurrentDispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 2,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await concurrentDispatcher.RunOnceAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, processed);
        Assert.Empty(store.Releases);
        Assert.Equal(2, outcomes.Count);
        Assert.Equal(1, outcomes.Count(static o => o == "lease_lost"));
        Assert.Equal(1, outcomes.Count(static o => o == "completion_failed"));
        Assert.Single(logger.Entries, e => e.EventId.Id == 2001);
        var warn3068 = Assert.Single(logger.Entries, e => e.EventId.Id == 3068);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", warn3068.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_KeyLane_HostShutdownBeforeDeferredFailure_SkipsFlushWithoutReleaseOr3068()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var fail0 = MakeDelivery("kl-stop-0", transport: "rmq", partitionKey: "k0", attemptCount: 1);
        using var hostCts = new CancellationTokenSource();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([fail0]);

        var pub = new FakePublisher
        {
            OnPublish = (_, _, _) =>
            {
                hostCts.Cancel();
                return Task.FromResult(new TransportPublishResult(true, false, "unroutable"));
            },
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 2,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(hostCts.Token).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(1, processed);
        Assert.Empty(store.Reschedules);
        Assert.Empty(store.Releases);
        Assert.Empty(outcomes);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 3068);
    }

    [Fact]
    public async Task Dispatcher_KeyLane_HostShutdownOceDuringDeferredFailure_IsNotSwallowed()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartOutcomeListener(telemetry, outcomes);

        var fail0 = MakeDelivery("kl-oce-0", transport: "rmq", partitionKey: "k0", attemptCount: 1);
        using var hostCts = new CancellationTokenSource();
        store.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([fail0]);
        store.OnReschedule = (_, _, _, _, _) =>
        {
            hostCts.Cancel();
            throw new OperationCanceledException(hostCts.Token);
        };

        var pub = new FakePublisher
        {
            OnPublish = (_, _, _) => Task.FromResult(new TransportPublishResult(true, false, "unroutable")),
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(2),
                MaxPublishConcurrency = 2,
            }),
            logger,
            new FakeTimeProvider(),
            telemetry: telemetry);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            dispatcher.RunOnceAsync(hostCts.Token).WaitAsync(TimeSpan.FromSeconds(5)));

        Assert.Empty(store.Releases);
        Assert.Empty(outcomes);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 3068);
    }

    private static MeterListener StartOutcomeListener(OutboxDispatcherTelemetry telemetry, ConcurrentQueue<string> outcomes)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (ReferenceEquals(inst.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
        {
            if (inst.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var t in tags)
                {
                    if (t.Key == "outcome")
                    {
                        outcomes.Enqueue((string)t.Value!);
                    }
                }
            }
        });
        listener.Start();
        return listener;
    }

    private sealed class LimitedHeaderNativeTransport : IMessageTransport
    {
        private readonly LimitedPublisher _publisher = new();

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            MessagingSystem = "kafka",
            MaxHeaderCount = 4,
        };

        public ITransportPublisher Publisher => _publisher;
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();
        public ConcurrentQueue<IReadOnlyList<TransportBatchItem>> Batches => _publisher.Batches;

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class LimitedPublisher : ITransportPublisher, ITransportBatchPublisher
        {
            public ConcurrentQueue<IReadOnlyList<TransportBatchItem>> Batches { get; } = new();

            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));

            public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(IReadOnlyList<TransportBatchItem> items, CancellationToken cancellationToken = default)
            {
                Batches.Enqueue(items);
                return Task.FromResult<IReadOnlyList<TransportBatchResult>>(
                    items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray());
            }
        }

        private sealed class NoOpProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    private static void UpdateMax(ref int location, int value)
    {
        int initial, computed;
        do
        {
            initial = Volatile.Read(ref location);
            computed = Math.Max(initial, value);
        }
        while (computed != initial && Interlocked.CompareExchange(ref location, computed, initial) != initial);
    }
}
