using System.Collections.Concurrent;
using System.Diagnostics;
using Aster.Messaging.Tests.Reliability;
using Aster.Messaging.Tests.Telemetry;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Tests;

[Collection(ActivityTestGroup.Name)]
public sealed class BatchPublishTests
{
    private const string SecretSentinel = "ASTER-SECRET-SENTINEL";

    private sealed class BatchCapableTransport : IMessageTransport
    {
        private readonly BatchPublisher _publisher = new();

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            NativeDeadLettering = true,
            MessagingSystem = "aster_batch_test",
            MaxHeaderCount = 16,
        };

        public ITransportPublisher Publisher => _publisher;
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public ConcurrentQueue<IReadOnlyList<TransportBatchItem>> NativeBatches { get; } = new();
        public ConcurrentQueue<MessageEnvelope> SinglePublishes { get; } = new();

        public Func<IReadOnlyList<TransportBatchItem>, CancellationToken, Task<IReadOnlyList<TransportBatchResult>>>? BatchHandler
        {
            get => _publisher.BatchHandler;
            set => _publisher.BatchHandler = value;
        }

        public Func<MessageEnvelope, CancellationToken, Task<TransportPublishResult>>? SingleHandler
        {
            get => _publisher.SingleHandler;
            set => _publisher.SingleHandler = value;
        }

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class BatchPublisher : ITransportPublisher, ITransportBatchPublisher
        {
            public Func<IReadOnlyList<TransportBatchItem>, CancellationToken, Task<IReadOnlyList<TransportBatchResult>>>? BatchHandler { get; set; }
            public Func<MessageEnvelope, CancellationToken, Task<TransportPublishResult>>? SingleHandler { get; set; }
            internal ConcurrentQueue<IReadOnlyList<TransportBatchItem>>? NativeBatches { get; set; }
            internal ConcurrentQueue<MessageEnvelope>? SinglePublishes { get; set; }

            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
            {
                SinglePublishes?.Enqueue(envelope);
                return SingleHandler?.Invoke(envelope, cancellationToken)
                    ?? Task.FromResult(new TransportPublishResult(true, true));
            }

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));

            public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
                IReadOnlyList<TransportBatchItem> items,
                CancellationToken cancellationToken = default)
            {
                NativeBatches?.Enqueue(items);
                if (BatchHandler is not null)
                {
                    return BatchHandler(items, cancellationToken);
                }

                return Task.FromResult<IReadOnlyList<TransportBatchResult>>(
                    items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToArray());
            }
        }

        public BatchCapableTransport()
        {
            _publisher.NativeBatches = NativeBatches;
            _publisher.SinglePublishes = SinglePublishes;
        }

        private sealed class NoOpProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    private static async Task<(IHost Host, BatchCapableTransport Transport, CapturingLoggerProvider Logs)> StartNativeBatchHostAsync(
        int maxMessageBodyBytes = 4 * 1024 * 1024)
    {
        BatchCapableTransport? captured = null;
        var logs = new CapturingLoggerProvider();

        var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.AddProvider(logs);
                l.SetMinimumLevel(LogLevel.Trace);
            })
            .ConfigureServices(s =>
            {
                s.AddAsterMessaging(m =>
                {
                    m.MaxMessageBodyBytes = maxMessageBodyBytes;
                    m.Telemetry.Enabled = true;
                    m.AddMessageContract<OrderCreated>();
                    m.AddMessageContract<OrderCancelled>();
                    m.AddTransport<BatchCapableTransport>("native", t => captured = t);
                });
            })
            .Build();

        await host.StartAsync();
        return (host, captured!, logs);
    }

    [Fact]
    public async Task BatchPublish_ValidationFailure_NothingSent()
    {
        var (host, transport, _) = await StartNativeBatchHostAsync(maxMessageBodyBytes: 256);
        try
        {
            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            var publishEndpoint = host.Services.GetRequiredService<IPublishEndpoint>();

            // Same implementation / lifetime check (tech-design-p10 §1.3).
            Assert.Same(publishEndpoint, endpoint);

            // Null messages -> ArgumentNullException.
            await Assert.ThrowsAsync<ArgumentNullException>(() => endpoint.PublishBatch<OrderCreated>(null!));

            // Empty -> ArgumentOutOfRangeException.
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => endpoint.PublishBatch(Array.Empty<OrderCreated>()));

            // Over MaxItems (1001) -> ArgumentOutOfRangeException.
            var tooMany = Enumerable.Range(0, TransportBatch.MaxItems + 1)
                .Select(i => new OrderCreated($"ord-{i}", i))
                .ToArray();
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => endpoint.PublishBatch(tooMany));

            // Null element in batch after valid element -> nothing sent.
            await Assert.ThrowsAsync<ArgumentNullException>(() =>
                endpoint.PublishBatch(new OrderCreated[] { new("ord-1", 1m), null! }));

            // Unattributed message -> nothing sent.
            await Assert.ThrowsAsync<ArgumentException>(() =>
                endpoint.PublishBatch(new[] { new UnattributedMessage("bad") }));

            // Oversized second message after valid first message -> nothing sent.
            await Assert.ThrowsAsync<ArgumentException>(() =>
                endpoint.PublishBatch(new[]
                {
                    new OrderCreated("ok", 1m),
                    new OrderCreated(new string('X', 512), 2m),
                }));

            // Reserved header on second message -> nothing sent.
            var calls = new List<string>();
            await Assert.ThrowsAsync<ArgumentException>(() =>
                endpoint.PublishBatch(
                    new[] { new OrderCreated("o1", 1m), new OrderCreated("o2", 2m) },
                    msg =>
                    {
                        calls.Add(msg.OrderId);
                        var opts = new PublishOptions();
                        if (msg.OrderId == "o2")
                        {
                            opts.Headers["aster-reserved"] = "nope";
                        }

                        return opts;
                    }));
            Assert.Equal(["o1", "o2"], calls);

            // Callback exception on second item -> nothing sent.
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                endpoint.PublishBatch(
                    new[] { new OrderCreated("o1", 1m), new OrderCreated("o2", 2m) },
                    msg => msg.OrderId == "o2" ? throw new InvalidOperationException("bad options") : new PublishOptions()));

            Assert.Empty(transport.NativeBatches);
            Assert.Empty(transport.SinglePublishes);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task BatchPublish_DuplicateMessageId_Throws()
    {
        var (host, transport, _) = await StartNativeBatchHostAsync();
        try
        {
            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            var items = new[]
            {
                new OrderCreated("o1", 1m),
                new OrderCreated("o2", 2m),
                new OrderCreated("o3", 3m),
            };

            await Assert.ThrowsAsync<ArgumentException>(() =>
                endpoint.PublishBatch(items, _ => new PublishOptions { MessageId = "duplicate-id-1" }));

            Assert.Empty(transport.NativeBatches);
            Assert.Empty(transport.SinglePublishes);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task BatchPublish_MixedTransports_Throws()
    {
        BatchCapableTransport? t1 = null;
        BatchCapableTransport? t2 = null;
        var logs = new CapturingLoggerProvider();

        var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.AddProvider(logs);
            })
            .ConfigureServices(s =>
            {
                s.AddAsterMessaging(m =>
                {
                    m.AddMessageContract<OrderCreated>();
                    m.AddTransport<BatchCapableTransport>("t1", t => t1 = t);
                    m.AddTransport<BatchCapableTransport>("t2", t => t2 = t);
                    m.UseDefaultTransport("t1");
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var runtime = host.Services.GetRequiredService<MessagingRuntime>();
            var items = new[]
            {
                new OrderCreated("first", 1m),
                new OrderCreated("second", 2m),
            };

            var ex = await Assert.ThrowsAsync<ArgumentException>(() =>
                runtime.PublishBatchAsync(
                    items,
                    options: null,
                    transportSelector: msg => msg.OrderId == "first" ? "t1" : "t2",
                    allowWhileStopping: false,
                    CancellationToken.None));

            Assert.Equal("All messages in a batch must target the same transport.", ex.Message);
            Assert.Empty(t1!.NativeBatches);
            Assert.Empty(t2!.NativeBatches);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task BatchPublish_PartialFailure_ThrowsWithIndexes_NoPayloadInMessage()
    {
        var (host, transport, logs) = await StartNativeBatchHostAsync();
        try
        {
            transport.BatchHandler = (items, _) =>
            {
                IReadOnlyList<TransportBatchResult> results =
                [
                    new TransportBatchResult(new TransportPublishResult(true, true)),
                    new TransportBatchResult(new TransportPublishResult(true, false, SecretSentinel)),
                    new TransportBatchResult(new TransportPublishResult(false, true, SecretSentinel)),
                    new TransportBatchResult(new TimeoutException(SecretSentinel)),
                    new TransportBatchResult(new MessageRejectedException(SecretSentinel)),
                    new TransportBatchResult(new TransportUnavailableException(SecretSentinel)),
                    new TransportBatchResult(new InvalidOperationException(SecretSentinel)),
                ];
                Assert.Equal(results.Count, items.Count);
                return Task.FromResult(results);
            };

            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            var messages = Enumerable.Range(0, 7)
                .Select(i => new OrderCreated($"secret-{SecretSentinel}-{i}", i))
                .ToArray();

            var ex = await Assert.ThrowsAsync<BatchPublishException>(() =>
                endpoint.PublishBatch(messages, m => new PublishOptions
                {
                    MessageId = $"msg-{m.Amount}",
                    Headers = { ["x-secret"] = SecretSentinel },
                }));

            Assert.Equal(1, ex.SucceededCount);
            Assert.Equal(6, ex.Failures.Count);
            Assert.DoesNotContain(SecretSentinel, ex.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(SecretSentinel, ex.ToString(), StringComparison.Ordinal);

            Assert.Equal(1, ex.Failures[0].Index);
            Assert.Equal("msg-1", ex.Failures[0].MessageId);
            Assert.Equal("unroutable", ex.Failures[0].Reason);

            Assert.Equal(2, ex.Failures[1].Index);
            Assert.Equal("msg-2", ex.Failures[1].MessageId);
            Assert.Equal("not-confirmed", ex.Failures[1].Reason);

            Assert.Equal(3, ex.Failures[2].Index);
            Assert.Equal("msg-3", ex.Failures[2].MessageId);
            Assert.Equal("timeout", ex.Failures[2].Reason);
            Assert.Equal(typeof(TimeoutException).FullName, ex.Failures[2].ExceptionType);

            Assert.Equal(4, ex.Failures[3].Index);
            Assert.Equal("rejected", ex.Failures[3].Reason);
            Assert.Equal(typeof(MessageRejectedException).FullName, ex.Failures[3].ExceptionType);

            Assert.Equal(5, ex.Failures[4].Index);
            Assert.Equal("transport-unavailable", ex.Failures[4].Reason);
            Assert.Equal(typeof(TransportUnavailableException).FullName, ex.Failures[4].ExceptionType);

            Assert.Equal(6, ex.Failures[5].Index);
            Assert.Equal("faulted", ex.Failures[5].Reason);
            Assert.Equal(typeof(InvalidOperationException).FullName, ex.Failures[5].ExceptionType);

            var warn2190 = Assert.Single(logs.Records, r => r.EventId.Id == 2190);
            Assert.Equal(LogLevel.Warning, warn2190.Level);
            Assert.DoesNotContain(logs.Entries, line => line.Contains(SecretSentinel, StringComparison.Ordinal));
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task BatchPublish_NonNativeTransport_SequentialFallback()
    {
        await using var fx = await ReliabilityFixture.StartAsync(plainTransport: true);
        var batchPublisher = fx.Host.Services.GetRequiredService<ITransportEnvelopeBatchPublisher>();
        var batchEndpoint = fx.Host.Services.GetRequiredService<IBatchPublishEndpoint>();
        var envFactory = fx.Host.Services.GetRequiredService<IMessageEnvelopeFactory>();

        Assert.False(batchPublisher.SupportsNativeBatch(fx.Transport.TransportName));

        await batchEndpoint.PublishBatch(
            [
                new OrderCreated("seq-1", 10m),
                new OrderCreated("seq-2", 20m),
                new OrderCreated("seq-3", 30m),
            ],
            m => new PublishOptions { MessageId = $"id-{m.OrderId}" });

        var published = fx.Transport.Published.ToArray();
        Assert.Equal(3, published.Length);
        Assert.Equal(["id-seq-1", "id-seq-2", "id-seq-3"], published.Select(p => p.MessageId).ToArray());

        // Direct ITransportEnvelopeBatchPublisher fallback propagates caller cancellation.
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var item = new TransportBatchItem(envFactory.Create(new OrderCreated("cxl", 1m)), Destination: null);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            batchPublisher.PublishBatch(fx.Transport.TransportName, [item], cts.Token));
    }

    [Fact]
    public async Task BatchPublish_Telemetry_NSpans_BatchSizeHistogram()
    {
        var (host, transport, _) = await StartNativeBatchHostAsync();
        try
        {
            var runtime = host.Services.GetRequiredService<MessagingRuntime>();
            using var capture = new TelemetryCapture(runtime);
            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();

            const int count = 4;
            var messages = Enumerable.Range(0, count).Select(i => new OrderCreated($"t-{i}", i)).ToArray();
            await endpoint.PublishBatch(messages, m => new PublishOptions { MessageId = $"tid-{m.Amount}" });

            var batch = Assert.Single(transport.NativeBatches);
            Assert.Equal(count, batch.Count);

            var producers = capture.ByKind(ActivityKind.Producer);
            Assert.Equal(count, producers.Count);
            for (var i = 0; i < count; i++)
            {
                Assert.Equal($"tid-{i}", producers[i].GetTagItem("messaging.message.id"));
                Assert.Equal(producers[i].Id, batch[i].Envelope.TraceParent);
                Assert.Equal("publish orders.created/v1", producers[i].DisplayName);
            }

            var sentMetrics = capture.Instrument("messaging.client.sent.messages");
            Assert.Equal(count, sentMetrics.Count);

            var durationMetrics = capture.Instrument("messaging.client.operation.duration");
            Assert.Equal(count, durationMetrics.Count);

            var batchSizeMetric = Assert.Single(capture.Instrument("aster.messaging.publish.batch_size"));
            Assert.Equal(count, batchSizeMetric.Value);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Metrics_BatchSize_TagsBounded()
    {
        var (host, _, _) = await StartNativeBatchHostAsync();
        try
        {
            var runtime = host.Services.GetRequiredService<MessagingRuntime>();
            using var capture = new TelemetryCapture(runtime);
            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();

            await endpoint.PublishBatch(
                [new OrderCreated("b1", 1m), new OrderCreated("b2", 2m)],
                m => new PublishOptions { PartitionKey = $"pk-{m.OrderId}", TenantId = "tenant-secret" });

            var measurement = Assert.Single(capture.Instrument("aster.messaging.publish.batch_size"));
            var tagKeys = measurement.Tags.Select(t => t.Key).ToHashSet(StringComparer.Ordinal);
            var allowed = new HashSet<string>(StringComparer.Ordinal)
            {
                MessagingTelemetry.MessagingSystem,
                MessagingTelemetry.TransportName,
                MessagingTelemetry.OperationName,
            };

            Assert.Subset(allowed, tagKeys);
            Assert.Contains(MessagingTelemetry.TransportName, tagKeys);
            Assert.Contains(MessagingTelemetry.OperationName, tagKeys);
            Assert.Equal("publish", TelemetryCapture.Tag(measurement, MessagingTelemetry.OperationName));
            Assert.Equal("native", TelemetryCapture.Tag(measurement, MessagingTelemetry.TransportName));
            Assert.Equal("aster_batch_test", TelemetryCapture.Tag(measurement, MessagingTelemetry.MessagingSystem));
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task EnvelopeBatchPublisher_InvalidItem_FailsOnlyInvalidIndex_ValidItemsPublished()
    {
        var (host, transport, _) = await StartNativeBatchHostAsync();
        try
        {
            var batchPublisher = host.Services.GetRequiredService<ITransportEnvelopeBatchPublisher>();
            var now = DateTimeOffset.UtcNow;

            MessageEnvelope MakeRawEnvelope(string id, int headerCount)
            {
                var headers = new Dictionary<string, string>(headerCount, StringComparer.Ordinal);
                for (var h = 0; h < headerCount; h++)
                {
                    headers[$"h-{h}"] = "v";
                }

                return new MessageEnvelope(
                    MessageId: id,
                    MessageType: "orders.created",
                    SchemaVersion: 1,
                    ContentType: "application/json",
                    CreatedAtUtc: now,
                    CorrelationId: null,
                    CausationId: null,
                    TraceParent: null,
                    TenantId: null,
                    PartitionKey: null,
                    Headers: headers,
                    Body: "{}"u8.ToArray());
            }

            // BatchCapableTransport has MaxHeaderCount = 16; item 1 has 17 headers, item 2 has invalid destination.
            var items = new TransportBatchItem[]
            {
                new(MakeRawEnvelope("env-ok-0", 1), Destination: null),
                new(MakeRawEnvelope("env-bad-headers-1", 17), Destination: null),
                new(MakeRawEnvelope("env-bad-dest-2", 1), Destination: "   "),
                new(MakeRawEnvelope("env-ok-3", 2), Destination: "valid-endpoint"),
            };

            var results = await batchPublisher.PublishBatch("native", items);

            Assert.Equal(4, results.Count);
            Assert.Null(results[0].Error);
            Assert.True(results[0].Result is { Confirmed: true, Routed: true });

            Assert.IsType<ArgumentException>(results[1].Error);
            Assert.Null(results[1].Result);

            Assert.IsType<ArgumentException>(results[2].Error);
            Assert.Null(results[2].Result);

            Assert.Null(results[3].Error);
            Assert.True(results[3].Result is { Confirmed: true, Routed: true });

            // Only the 2 valid items (indices 0 and 3) are forwarded to the native transport.
            var sentBatch = Assert.Single(transport.NativeBatches);
            Assert.Equal(2, sentBatch.Count);
            Assert.Equal("env-ok-0", sentBatch[0].Envelope.MessageId);
            Assert.Equal("env-ok-3", sentBatch[1].Envelope.MessageId);

            // When every item is invalid, nothing is forwarded and per-index validation errors are returned.
            var allInvalid = await batchPublisher.PublishBatch(
                "native",
                [
                    new TransportBatchItem(null!, Destination: null),
                    new TransportBatchItem(MakeRawEnvelope("env-bad-all", 17), Destination: null),
                ]);

            Assert.Equal(2, allInvalid.Count);
            Assert.IsType<ArgumentNullException>(allInvalid[0].Error);
            Assert.IsType<ArgumentException>(allInvalid[1].Error);
            Assert.Single(transport.NativeBatches);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task BatchPublish_DecoratedPublishEndpoint_DoesNotBreakBatchEndpointResolution()
    {
        BatchCapableTransport? captured = null;
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddAsterMessaging(m =>
                {
                    m.AddMessageContract<OrderCreated>();
                    m.AddTransport<BatchCapableTransport>("native", t => captured = t);
                });

                // Simulate a user replacing/decorating IPublishEndpoint with a wrapper that does NOT implement IBatchPublishEndpoint.
                var original = s.Last(d => d.ServiceType == typeof(IPublishEndpoint));
                s.Remove(original);
                s.AddSingleton<IPublishEndpoint>(sp =>
                {
                    var inner = original.ImplementationFactory is not null
                        ? (IPublishEndpoint)original.ImplementationFactory(sp)
                        : (IPublishEndpoint)sp.GetRequiredService(original.ImplementationType!);
                    return new DecoratedPublishEndpoint(inner);
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publishEndpoint = host.Services.GetRequiredService<IPublishEndpoint>();
            Assert.IsType<DecoratedPublishEndpoint>(publishEndpoint);

            var batchEndpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            await batchEndpoint.PublishBatch([new OrderCreated("dec-1", 10m), new OrderCreated("dec-2", 20m)]);

            var batch = Assert.Single(captured!.NativeBatches);
            Assert.Equal(2, batch.Count);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    private sealed class DecoratedPublishEndpoint(IPublishEndpoint inner) : IPublishEndpoint
    {
        public Task Publish<TMessage>(TMessage message, PublishOptions? options = null, CancellationToken cancellationToken = default)
            where TMessage : notnull =>
            inner.Publish(message, options, cancellationToken);
    }

    [Fact]
    public async Task BatchPublish_TransportReturnsNullElement_MapsToTransportUnavailable_PreservesOthers()
    {
        var (host, transport, _) = await StartNativeBatchHostAsync();
        try
        {
            transport.BatchHandler = (items, _) =>
            {
                Assert.Equal(3, items.Count);
                IReadOnlyList<TransportBatchResult> results =
                [
                    new TransportBatchResult(new TransportPublishResult(true, true)),
                    null!,
                    new TransportBatchResult(new TransportPublishResult(true, true)),
                ];
                return Task.FromResult(results);
            };

            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            var messages = new[]
            {
                new OrderCreated("null-ok-0", 1m),
                new OrderCreated("null-bad-1", 2m),
                new OrderCreated("null-ok-2", 3m),
            };

            var ex = await Assert.ThrowsAsync<BatchPublishException>(() =>
                endpoint.PublishBatch(messages, m => new PublishOptions { MessageId = $"id-{m.OrderId}" }));

            Assert.Equal(2, ex.SucceededCount);
            var failure = Assert.Single(ex.Failures);
            Assert.Equal(1, failure.Index);
            Assert.Equal("id-null-bad-1", failure.MessageId);
            Assert.Equal("transport-unavailable", failure.Reason);
            Assert.Equal(typeof(TransportUnavailableException).FullName, failure.ExceptionType);

            // Also verify direct ITransportEnvelopeBatchPublisher path preserves other items and maps null element without NRE.
            var envelopeBatch = host.Services.GetRequiredService<ITransportEnvelopeBatchPublisher>();
            var envFactory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var envItems = messages.Select(m => new TransportBatchItem(envFactory.Create(m), Destination: null)).ToArray();

            var envResults = await envelopeBatch.PublishBatch("native", envItems);
            Assert.Equal(3, envResults.Count);
            Assert.True(envResults[0].Result is { Confirmed: true, Routed: true });
            Assert.IsType<TransportUnavailableException>(envResults[1].Error);
            Assert.Null(envResults[1].Result);
            Assert.True(envResults[2].Result is { Confirmed: true, Routed: true });
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task PublishAndPublishBatch_ReservedHeader_ThrowConsistentMessage()
    {
        var (host, transport, _) = await StartNativeBatchHostAsync();
        try
        {
            var publishEndpoint = host.Services.GetRequiredService<IPublishEndpoint>();
            var batchEndpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            var msg = new OrderCreated("res-1", 10m);

            var singleEx = await Assert.ThrowsAsync<ArgumentException>(() =>
                publishEndpoint.Publish(msg, new PublishOptions { Headers = { ["aster-custom"] = "1" } }));
            var batchEx = await Assert.ThrowsAsync<ArgumentException>(() =>
                batchEndpoint.PublishBatch(
                    [msg],
                    _ => new PublishOptions { Headers = { ["aster-custom"] = "1" } }));

            Assert.Equal(batchEx.Message, singleEx.Message);
            Assert.Contains("cannot be used in MessageOptions.Headers.", singleEx.Message, StringComparison.Ordinal);
            Assert.Empty(transport.NativeBatches);
            Assert.Empty(transport.SinglePublishes);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    private sealed class NonArrayResultList(IReadOnlyList<TransportBatchResult> inner) : IReadOnlyList<TransportBatchResult>
    {
        public TransportBatchResult this[int index] => inner[index];
        public int Count => inner.Count;
        public IEnumerator<TransportBatchResult> GetEnumerator() => inner.GetEnumerator();
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    [Fact]
    public async Task BatchPublish_NativeBatchReturnsNonArrayIReadOnlyList_SyncAndAsync_HandledCorrectly()
    {
        BatchCapableTransport? transport = null;
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddAsterMessaging(m =>
                {
                    m.Telemetry.Enabled = false;
                    m.AddMessageContract<OrderCreated>();
                    m.AddTransport<BatchCapableTransport>("native", t => transport = t);
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            var messages = new[] { new OrderCreated("nl-1", 1m), new OrderCreated("nl-2", 2m) };

            // 1. Sync-completed non-array IReadOnlyList (all succeeded)
            transport!.BatchHandler = (items, _) =>
            {
                IReadOnlyList<TransportBatchResult> list = new NonArrayResultList(
                    items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToList());
                Assert.False(list is TransportBatchResult[]);
                return Task.FromResult(list);
            };
            await endpoint.PublishBatch(messages);

            // 2. Async-completed non-array IReadOnlyList (all succeeded)
            transport.BatchHandler = async (items, ct) =>
            {
                await Task.Yield();
                IReadOnlyList<TransportBatchResult> list = new NonArrayResultList(
                    items.Select(static _ => new TransportBatchResult(new TransportPublishResult(true, true))).ToList());
                return list;
            };
            await endpoint.PublishBatch(messages);

            // 3. Sync-completed non-array IReadOnlyList (partial failure)
            transport.BatchHandler = (_, _) =>
            {
                IReadOnlyList<TransportBatchResult> list = new NonArrayResultList(
                [
                    new TransportBatchResult(new TransportPublishResult(true, true)),
                    new TransportBatchResult(new TransportPublishResult(Routed: false, Confirmed: true)),
                ]);
                return Task.FromResult(list);
            };
            var syncEx = await Assert.ThrowsAsync<BatchPublishException>(() => endpoint.PublishBatch(messages));
            Assert.Equal(1, syncEx.SucceededCount);
            Assert.Equal(1, Assert.Single(syncEx.Failures).Index);

            // 4. Async-completed non-array IReadOnlyList (partial failure)
            transport.BatchHandler = async (_, _) =>
            {
                await Task.Yield();
                return new NonArrayResultList(
                [
                    new TransportBatchResult(new TransportPublishResult(Routed: false, Confirmed: true)),
                    new TransportBatchResult(new TransportPublishResult(true, true)),
                ]);
            };
            var asyncEx = await Assert.ThrowsAsync<BatchPublishException>(() => endpoint.PublishBatch(messages));
            Assert.Equal(1, asyncEx.SucceededCount);
            Assert.Equal(0, Assert.Single(asyncEx.Failures).Index);

            Assert.Equal(4, transport.NativeBatches.Count);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task BatchPublish_FastPath_OversizedBody_ThrowsArgumentExceptionWithEnvelopeParam()
    {
        BatchCapableTransport? transport = null;
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddAsterMessaging(m =>
                {
                    m.Telemetry.Enabled = false;
                    m.MaxMessageBodyBytes = 32;
                    m.AddMessageContract<OrderCreated>();
                    m.AddTransport<BatchCapableTransport>("native", t => transport = t);
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var endpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
            var ex = await Assert.ThrowsAsync<ArgumentException>(() =>
                endpoint.PublishBatch([new OrderCreated(new string('A', 64), 1m)]));
            Assert.Equal("envelope", ex.ParamName);
            Assert.Contains("MaxMessageBodyBytes", ex.Message, StringComparison.Ordinal);
            Assert.Empty(transport!.NativeBatches);
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
