using System.Collections.Concurrent;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Tests;

public sealed class ConsumePipelineTests
{
    private sealed class SentinelTracker
    {
        public TaskCompletionSource SentinelDone { get; } = TestAsync.NewTcs();
        public ConcurrentQueue<OrderCreated> ReceivedOrders { get; } = new();
    }

    private sealed class OrderAndSentinelConsumer(SentinelTracker tracker) : IConsumer<OrderCreated>, IConsumer<SentinelPing>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            tracker.ReceivedOrders.Enqueue(context.Message);
            return Task.CompletedTask;
        }

        public Task Consume(ConsumeContext<SentinelPing> context)
        {
            tracker.SentinelDone.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class ScopedDependency : IAsyncDisposable
    {
        public Guid Id { get; } = Guid.NewGuid();
        public Action<Guid>? OnDisposed { get; set; }

        public ValueTask DisposeAsync()
        {
            OnDisposed?.Invoke(Id);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ScopeRecorder
    {
        public ConcurrentQueue<Guid> ObservedIds { get; } = new();
        public ConcurrentQueue<Guid> DisposedIds { get; } = new();
        public TaskCompletionSource Done { get; } = TestAsync.NewTcs();
        public int TargetCount { get; set; } = 2;
        public bool ShouldThrow { get; set; }
    }

    private sealed class ScopedCheckConsumer(ScopedDependency dep, ScopeRecorder recorder) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            dep.OnDisposed = id =>
            {
                recorder.DisposedIds.Enqueue(id);
                if (recorder.DisposedIds.Count >= recorder.TargetCount)
                {
                    recorder.Done.TrySetResult();
                }
            };
            recorder.ObservedIds.Enqueue(dep.Id);

            if (recorder.ShouldThrow)
            {
                throw new InvalidOperationException("consumer-boom-secret-payload-999");
            }

            return Task.CompletedTask;
        }
    }

    private sealed class DownstreamConsumer(TaskCompletionSource<MessageEnvelope> tcs) : IConsumer<AuditLogged>
    {
        public Task Consume(ConsumeContext<AuditLogged> context)
        {
            tcs.TrySetResult(context.Envelope);
            return Task.CompletedTask;
        }
    }

    private sealed class ForwardingOptionsHolder
    {
        public PublishOptions? OptionsToUse { get; set; }
        public CancellationToken? TokenToUse { get; set; }
    }

    private sealed class ForwardingConsumer(ForwardingOptionsHolder holder) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            await context.PublishEndpoint.Publish(
                new AuditLogged("forwarded"),
                holder.OptionsToUse,
                holder.TokenToUse ?? default);
        }
    }

    private sealed class SendForwardingConsumer : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            var ep = await context.SendEndpointProvider.GetSendEndpoint(new EndpointAddress("downstream"));
            await ep.Send(new AuditLogged("sent"));
        }
    }

    private sealed class TokenObservingTransport : IMessageTransport
    {
        private readonly InMemoryTransport _inner = new();
        public TaskCompletionSource<CancellationToken> ObservedPublishToken { get; } = TestAsync.NewTcs<CancellationToken>();
        public ITransportCapabilities Capabilities => _inner.Capabilities;
        public ITransportPublisher Publisher { get; }
        public IEndpointProvisioner Provisioner => _inner.Provisioner;

        public TokenObservingTransport()
        {
            Publisher = new ObservingPublisher(this, _inner.Publisher);
        }

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            _inner.CreateConsumer(endpoint, handler);

        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        private sealed class ObservingPublisher(TokenObservingTransport owner, ITransportPublisher inner) : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
            {
                if (envelope.MessageType == "audit.logged")
                {
                    owner.ObservedPublishToken.TrySetResult(cancellationToken);
                }

                return inner.Publish(envelope, cancellationToken);
            }

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                inner.Send(envelope, destination, cancellationToken);
        }
    }

    private static MessageEnvelope RawEnvelope(
        string messageType = "orders.created",
        int schemaVersion = 1,
        string contentType = "application/json",
        byte[]? body = null,
        string? messageId = null,
        string? correlationId = null,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        return new MessageEnvelope(
            MessageId: messageId ?? Guid.NewGuid().ToString("N"),
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: contentType,
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: correlationId,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"orderId\":\"1\",\"amount\":5}"));
    }

    private static async Task SendSentinelAndWait(InMemoryTransport transport, string endpointName, SentinelTracker tracker)
    {
        var sentinelBody = Encoding.UTF8.GetBytes("{\"id\":\"s\"}");
        await transport.Publisher.Send(RawEnvelope("sentinel.ping", 1, "application/json", sentinelBody), endpointName);
        await tracker.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
    }

    [Fact]
    public async Task Consume_ContentTypeMismatch_Rejected()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        await transport!.Publisher.Send(RawEnvelope(contentType: "application/xml"), "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        Assert.Empty(tracker.ReceivedOrders);
        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);
        Assert.Equal(typeof(MessageRejectedException).FullName, dl.ExceptionType);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ContentTypeWithCharsetUtf8_Accepted()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        await transport!.Publisher.Send(RawEnvelope(contentType: "application/json; charset=utf-8"), "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        var received = Assert.Single(tracker.ReceivedOrders);
        Assert.Equal("1", received.OrderId);
        Assert.Empty(transport.GetDeadLetters("order-and-sentinel"));

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_UnknownContractId_Rejected()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        await transport!.Publisher.Send(RawEnvelope(messageType: "unknown.event", schemaVersion: 1), "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ContractInRegistryButNotBoundToEndpoint_Rejected()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddMessageContract<OrderCancelled>();
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        var body = Encoding.UTF8.GetBytes("{\"orderId\":\"99\"}");
        await transport!.Publisher.Send(RawEnvelope("orders.cancelled", 1, "application/json", body), "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_WireTypeNameNeverResolvesClrType()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        await transport!.Publisher.Send(
            RawEnvelope(messageType: "System.Diagnostics.Process", schemaVersion: 1),
            "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);
        Assert.Empty(tracker.ReceivedOrders);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_OversizedBody_Rejected()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.MaxMessageBodyBytes = 64;
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        var oversized = Encoding.UTF8.GetBytes($"{{\"orderId\":\"{new string('a', 100)}\",\"amount\":1}}");
        await transport!.Publisher.Send(RawEnvelope(body: oversized), "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_JsonNullBody_Rejected()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        await transport!.Publisher.Send(RawEnvelope(body: Encoding.UTF8.GetBytes("null")), "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);

        await host.StopAsync();
    }

    [Fact]
    public void Consume_MalformedJson_Rejected_NoInnerException_NoPayloadInMessage()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var badJson = Encoding.UTF8.GetBytes("{\"orderId\":\"SUPER-SECRET-TOKEN-123\", broken");

        var ex = Assert.Throws<MessageRejectedException>(() =>
            serializer.Deserialize(badJson, typeof(OrderCreated)));

        Assert.Null(ex.InnerException);
        Assert.DoesNotContain("SUPER-SECRET-TOKEN-123", ex.Message, StringComparison.Ordinal);

        var nullEx = Assert.Throws<MessageRejectedException>(() =>
            serializer.Deserialize(Encoding.UTF8.GetBytes("null"), typeof(OrderCreated)));

        Assert.Null(nullEx.InnerException);
    }

    [Fact]
    public async Task Consume_EnvelopeLimitsViolated_Rejected()
    {
        InMemoryTransport? transport = null;
        var tracker = new SentinelTracker();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(tracker));

        await host.StartAsync();

        await transport!.Publisher.Send(RawEnvelope(correlationId: "bad\r\ninjection"), "order-and-sentinel");
        await SendSentinelAndWait(transport, "order-and-sentinel", tracker);

        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_NewScopePerMessage_AndScopeDisposed()
    {
        var recorder = new ScopeRecorder { TargetCount = 2 };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<ScopedCheckConsumer>();
                b.ConfigureEndpoint<ScopedCheckConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s =>
            {
                s.AddSingleton(recorder);
                s.AddScoped<ScopedDependency>();
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("1", 1m));
        await publisher.Publish(new OrderCreated("2", 2m));

        await recorder.Done.Task.WaitAsync(TestAsync.SafetyTimeout);

        var observed = recorder.ObservedIds.ToArray();
        var disposed = recorder.DisposedIds.ToArray();
        Assert.Equal(2, observed.Length);
        Assert.NotEqual(observed[0], observed[1]);
        Assert.Equal(observed, disposed);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ScopeDisposedAfterConsumerFailure()
    {
        var recorder = new ScopeRecorder { TargetCount = 1, ShouldThrow = true };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<ScopedCheckConsumer>();
            },
            s =>
            {
                s.AddSingleton(recorder);
                s.AddScoped<ScopedDependency>();
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("fail", 1m));

        await recorder.Done.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Single(recorder.ObservedIds);
        Assert.Equal(recorder.ObservedIds.ToArray(), recorder.DisposedIds.ToArray());

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ContextPublish_InheritsCorrelation_CausationIsMessageId()
    {
        var downstreamTcs = TestAsync.NewTcs<MessageEnvelope>();
        var holder = new ForwardingOptionsHolder();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<ForwardingConsumer>();
                b.AddConsumer<DownstreamConsumer>();
            },
            s =>
            {
                s.AddSingleton(downstreamTcs);
                s.AddSingleton(holder);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("orig", 5m), new PublishOptions
        {
            MessageId = "origin-msg-id",
            CorrelationId = "root-corr-id",
        });

        var forwarded = await downstreamTcs.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal("root-corr-id", forwarded.CorrelationId);
        Assert.Equal("origin-msg-id", forwarded.CausationId);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ContextSend_InheritsCorrelation_CausationIsMessageId()
    {
        var downstreamTcs = TestAsync.NewTcs<MessageEnvelope>();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<SendForwardingConsumer>();
                b.AddConsumer<DownstreamConsumer>();
            },
            s => s.AddSingleton(downstreamTcs));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("orig-send", 5m), new PublishOptions
        {
            MessageId = "origin-send-id",
            CorrelationId = "root-send-corr",
        });

        var forwarded = await downstreamTcs.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal("root-send-corr", forwarded.CorrelationId);
        Assert.Equal("origin-send-id", forwarded.CausationId);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ContextPublish_CallerCausationNotOverridden()
    {
        var downstreamTcs = TestAsync.NewTcs<MessageEnvelope>();
        var holder = new ForwardingOptionsHolder
        {
            OptionsToUse = new PublishOptions
            {
                CausationId = "explicit-causation",
                CorrelationId = "explicit-correlation",
            },
        };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<ForwardingConsumer>();
                b.AddConsumer<DownstreamConsumer>();
            },
            s =>
            {
                s.AddSingleton(downstreamTcs);
                s.AddSingleton(holder);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("orig", 5m), new PublishOptions
        {
            MessageId = "origin-msg-id",
            CorrelationId = "root-corr-id",
        });

        var forwarded = await downstreamTcs.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal("explicit-correlation", forwarded.CorrelationId);
        Assert.Equal("explicit-causation", forwarded.CausationId);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ContextPublish_DefaultTokenUsesConsumeToken()
    {
        TokenObservingTransport? transport = null;
        var downstreamTcs = TestAsync.NewTcs<MessageEnvelope>();
        var holder = new ForwardingOptionsHolder { TokenToUse = default };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<TokenObservingTransport>("default", t => transport = t);
                b.AddConsumer<ForwardingConsumer>();
                b.AddConsumer<DownstreamConsumer>();
            },
            s =>
            {
                s.AddSingleton(downstreamTcs);
                s.AddSingleton(holder);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("tok", 1m));

        var observedToken = await transport!.ObservedPublishToken.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.True(observedToken.CanBeCanceled);

        await host.StopAsync();
    }

    [Fact]
    public async Task Consume_ConsumerThrows_DeadLetteredConsumerFaulted_NoPayloadInLogs()
    {
        InMemoryTransport? transport = null;
        var recorder = new ScopeRecorder { TargetCount = 1, ShouldThrow = true };
        using var loggerProvider = new CapturingLoggerProvider();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<ScopedCheckConsumer>();
            },
            s =>
            {
                s.AddSingleton(recorder);
                s.AddScoped<ScopedDependency>();
                s.AddLogging(l =>
                {
                    l.ClearProviders();
                    l.SetMinimumLevel(LogLevel.Trace);
                    l.AddProvider(loggerProvider);
                });
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        const string secretOrderId = "ULTRA-SECRET-PAYLOAD-42";
        await publisher.Publish(new OrderCreated(secretOrderId, 999m));

        await recorder.Done.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Stop gracefully so dead-letter write finishes cleanly before inspecting.
        await host.StopAsync();

        var dl = Assert.Single(transport!.GetDeadLetters("scoped-check"));
        Assert.Equal("consumer-faulted", dl.Reason);
        Assert.Equal(typeof(InvalidOperationException).FullName, dl.ExceptionType);

        foreach (var entry in loggerProvider.Entries)
        {
            Assert.DoesNotContain(secretOrderId, entry, StringComparison.Ordinal);
            Assert.DoesNotContain("consumer-boom-secret-payload-999", entry, StringComparison.Ordinal);
        }
    }
}
