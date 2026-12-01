using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class DispatcherConcurrencyUnitTests
{
    private sealed class CapturingLogger<T> : ILogger<T>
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
            Entries.Enqueue((logLevel, eventId, formatter(state, exception)));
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
        // 1. Same transport chunks strictly sequentially up to min(C, MaxItems) => [3, 3, 1].
        var store1 = new BatchCapableFakeStore();
        var kafka7 = Enumerable.Range(0, 7).Select(i => MakeDelivery($"kf-{i}", transport: "kafka")).ToArray();
        store1.OnClaim = (_, _, _, _) => Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(kafka7);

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
            Assert.Equal(7, processed1);
            Assert.False(kafkaOverlap);
            Assert.Equal([3, 3, 1], kafkaChunks);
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

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("rmq"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            new CapturingLogger<OutboxDispatcher>(),
            new FakeTimeProvider());

        var runTask = dispatcher.RunOnceAsync(CancellationToken.None);
        await d1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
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
        var telemetry = new OutboxDispatcherTelemetry(enabled: true);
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
    }

    [Fact]
    public async Task Dispatcher_BatchMarkLost_RecordsLeaseLostOnlyForLost()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        var telemetry = new OutboxDispatcherTelemetry(enabled: true);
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
    public async Task Dispatcher_BatchMarkThrows_NoReschedule_LeaseLost()
    {
        var store = new BatchCapableFakeStore();
        var logger = new CapturingLogger<OutboxDispatcher>();
        var telemetry = new OutboxDispatcherTelemetry(enabled: true);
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
        Assert.Equal(["lease_lost", "lease_lost"], outcomes.ToArray());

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
        var telemetry = new OutboxDispatcherTelemetry(enabled: true);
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
