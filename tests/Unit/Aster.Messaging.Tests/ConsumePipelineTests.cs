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

    private sealed class SendTokenPropagationHolder
    {
        public CancellationTokenSource ExplicitTokenSource { get; } = new();
        public TaskCompletionSource<CancellationToken> ObservedSendToken { get; } = TestAsync.NewTcs<CancellationToken>();
    }

    private sealed class SendTokenForwardingConsumer(SendTokenPropagationHolder holder) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            var ep = await context.SendEndpointProvider.GetSendEndpoint(
                new EndpointAddress("downstream"),
                holder.ExplicitTokenSource.Token);
            await ep.Send(new AuditLogged("sent-with-provider-token"), options: null, cancellationToken: default);
        }
    }

    private sealed class BlockingPublishState
    {
        public TaskCompletionSource PublishEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource PublishCancelled { get; } = TestAsync.NewTcs();
        public TaskCompletionSource NeverReleased { get; } = TestAsync.NewTcs();
    }

    private sealed class BlockingPublishTransport(BlockingPublishState state) : IMessageTransport
    {
        private readonly InMemoryTransport _inner = new();
        public ITransportCapabilities Capabilities => _inner.Capabilities;
        public ITransportPublisher Publisher { get; } = null!;
        public IEndpointProvisioner Provisioner => _inner.Provisioner;

        public BlockingPublishTransport()
            : this(new BlockingPublishState())
        {
        }

        public BlockingPublishState State { get; private set; } = state;

        public void AttachState(BlockingPublishState s) => State = s;

        private ITransportPublisher? _publisher;
        ITransportPublisher IMessageTransport.Publisher => _publisher ??= new BlockingPublisher(this, _inner.Publisher);

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            _inner.CreateConsumer(endpoint, handler);

        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        private sealed class BlockingPublisher(BlockingPublishTransport owner, ITransportPublisher inner) : ITransportPublisher
        {
            public async Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
            {
                if (envelope.MessageType == "audit.logged")
                {
                    owner.State.PublishEntered.TrySetResult();
                    try
                    {
                        await owner.State.NeverReleased.Task.WaitAsync(cancellationToken);
                    }
                    catch (OperationCanceledException)
                    {
                        owner.State.PublishCancelled.TrySetResult();
                        throw;
                    }
                }

                return await inner.Publish(envelope, cancellationToken);
            }

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                inner.Send(envelope, destination, cancellationToken);
        }
    }

    private sealed class SendTokenObservingTransport : IMessageTransport
    {
        private readonly InMemoryTransport _inner = new();
        public SendTokenPropagationHolder? Holder { get; set; }
        public ITransportCapabilities Capabilities => _inner.Capabilities;
        public ITransportPublisher Publisher { get; }
        public IEndpointProvisioner Provisioner => _inner.Provisioner;

        public SendTokenObservingTransport()
        {
            Publisher = new ObservingSendPublisher(this, _inner.Publisher);
        }

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            _inner.CreateConsumer(endpoint, handler);

        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        private sealed class ObservingSendPublisher(SendTokenObservingTransport owner, ITransportPublisher inner) : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                inner.Publish(envelope, cancellationToken);

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
            {
                if (envelope.MessageType == "audit.logged")
                {
                    owner.Holder?.ObservedSendToken.TrySetResult(cancellationToken);
                }

                return inner.Send(envelope, destination, cancellationToken);
            }
        }
    }

    private sealed class SecretLeakingRejectedSerializer : IMessageSerializer
    {
        private readonly SystemTextJsonMessageSerializer _inner = new();

        public string ContentType => _inner.ContentType;

        public ReadOnlyMemory<byte> Serialize(object message, Type messageType) =>
            _inner.Serialize(message, messageType);

        public object Deserialize(ReadOnlyMemory<byte> body, Type messageType)
        {
            if (messageType == typeof(OrderCreated))
            {
                throw new MessageRejectedException("secret-xyz payload leak");
            }

            return _inner.Deserialize(body, messageType);
        }
    }

    private sealed class ExceptionInspectingTransport : IMessageTransport
    {
        private readonly InMemoryTransport _inner = new();
        public TaskCompletionSource<Exception?> CapturedHandlerException { get; } = TestAsync.NewTcs<Exception?>();
        public ITransportCapabilities Capabilities => _inner.Capabilities;
        public ITransportPublisher Publisher => _inner.Publisher;
        public IEndpointProvisioner Provisioner => _inner.Provisioner;

        public IReadOnlyList<DeadLetteredMessage> GetDeadLetters(string endpointName) => _inner.GetDeadLetters(endpointName);

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            _inner.CreateConsumer(endpoint, async (msg, ct) =>
            {
                try
                {
                    await handler(msg, ct);
                }
                catch (Exception ex)
                {
                    if (msg.Envelope.MessageType == "orders.created")
                    {
                        CapturedHandlerException.TrySetResult(ex);
                    }

                    throw;
                }
            });

        public ValueTask DisposeAsync() => _inner.DisposeAsync();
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

    private static async Task SendSentinelAndWait(ITransportPublisher publisher, string endpointName, SentinelTracker tracker)
    {
        var sentinelBody = Encoding.UTF8.GetBytes("{\"id\":\"s\"}");
        await publisher.Send(RawEnvelope("sentinel.ping", 1, "application/json", sentinelBody), endpointName);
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
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

        Assert.Empty(tracker.ReceivedOrders);
        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);
        Assert.Equal(typeof(MessageRejectedException).FullName, dl.ExceptionType);

        await host.StopAsync();
    }

    [Theory]
    [InlineData("application/json; charset=utf-8")]
    [InlineData("application/json; charset=\"utf-8\"")]
    [InlineData("APPLICATION/JSON; CHARSET=\"UTF-8\"")]
    public async Task Consume_ContentTypeWithCharsetUtf8_Accepted(string contentType)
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

        await transport!.Publisher.Send(RawEnvelope(contentType: contentType), "order-and-sentinel");
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

        var received = Assert.Single(tracker.ReceivedOrders);
        Assert.Equal("1", received.OrderId);
        Assert.Empty(transport.GetDeadLetters("order-and-sentinel"));

        await host.StopAsync();
    }

    [Theory]
    [InlineData("application/json; charset=\"utf-8")]
    [InlineData("application/json; charset=utf-8\"")]
    [InlineData("application/json; charset=\"\"utf-8\"\"")]
    public async Task Consume_ContentTypeUnbalancedQuotes_Rejected(string contentType)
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

        await transport!.Publisher.Send(RawEnvelope(contentType: contentType), "order-and-sentinel");
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

        Assert.Empty(tracker.ReceivedOrders);
        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);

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
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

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
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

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
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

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
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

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
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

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
    public async Task Consume_CustomSerializerThrowsMessageRejectedWithSecret_ReplacedWithFixedMessageNoSecret()
    {
        ExceptionInspectingTransport? transport = null;
        var tracker = new SentinelTracker();
        using var loggerProvider = new CapturingLoggerProvider();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<ExceptionInspectingTransport>("default", t => transport = t);
                b.UseSerializer(new SecretLeakingRejectedSerializer());
                b.AddConsumer<OrderAndSentinelConsumer>();
                b.ConfigureEndpoint<OrderAndSentinelConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s =>
            {
                s.AddSingleton(tracker);
                s.AddLogging(l =>
                {
                    l.ClearProviders();
                    l.SetMinimumLevel(LogLevel.Trace);
                    l.AddProvider(loggerProvider);
                });
            });

        await host.StartAsync();

        await transport!.Publisher.Send(RawEnvelope(), "order-and-sentinel");
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

        var caught = await transport.CapturedHandlerException.Task.WaitAsync(TestAsync.SafetyTimeout);
        var rejectedEx = Assert.IsType<MessageRejectedException>(caught);
        Assert.Null(rejectedEx.InnerException);
        Assert.DoesNotContain("secret-xyz", rejectedEx.Message, StringComparison.Ordinal);

        var dl = Assert.Single(transport.GetDeadLetters("order-and-sentinel"));
        Assert.Equal("rejected", dl.Reason);
        Assert.Equal(typeof(MessageRejectedException).FullName, dl.ExceptionType);

        foreach (var entry in loggerProvider.Entries)
        {
            Assert.DoesNotContain("secret-xyz", entry, StringComparison.Ordinal);
        }

        await host.StopAsync();
    }

    public static TheoryData<string, MessageEnvelope> InvalidIncomingEnvelopes()
    {
        var tooManyHeaders = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var i = 0; i < 65; i++)
        {
            tooManyHeaders[$"k-{i}"] = "v";
        }

        return new TheoryData<string, MessageEnvelope>
        {
            { "correlation-crlf", RawEnvelope(correlationId: "bad\r\ninjection") },
            { "header-count-over-64", RawEnvelope(headers: tooManyHeaders) },
            { "header-key-control-char", RawEnvelope(headers: new Dictionary<string, string> { ["bad\nkey"] = "v" }) },
            { "header-key-over-128", RawEnvelope(headers: new Dictionary<string, string> { [new string('k', 129)] = "v" }) },
            { "header-value-control-char", RawEnvelope(headers: new Dictionary<string, string> { ["k"] = "bad\rval" }) },
            { "header-value-over-4096", RawEnvelope(headers: new Dictionary<string, string> { ["k"] = new string('v', 4097) }) },
            { "message-id-over-128", RawEnvelope(messageId: new string('m', 129)) },
            { "schema-version-zero", RawEnvelope(schemaVersion: 0) },
        };
    }

    [Theory]
    [MemberData(nameof(InvalidIncomingEnvelopes))]
    public async Task Consume_EnvelopeLimitsViolated_Rejected(string caseName, MessageEnvelope invalidEnvelope)
    {
        Assert.NotEmpty(caseName);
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

        await transport!.Publisher.Send(invalidEnvelope, "order-and-sentinel");
        await SendSentinelAndWait(transport.Publisher, "order-and-sentinel", tracker);

        Assert.Empty(tracker.ReceivedOrders);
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
    public async Task Consume_ContextSend_GetSendEndpointCancellationTokenPropagatesToSend()
    {
        var downstreamTcs = TestAsync.NewTcs<MessageEnvelope>();
        var holder = new SendTokenPropagationHolder();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<SendTokenObservingTransport>("default", t => t.Holder = holder);
                b.AddConsumer<SendTokenForwardingConsumer>();
                b.AddConsumer<DownstreamConsumer>();
            },
            s =>
            {
                s.AddSingleton(downstreamTcs);
                s.AddSingleton(holder);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("tok-send", 1m));

        var observedToken = await holder.ObservedSendToken.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(holder.ExplicitTokenSource.Token, observedToken);

        await host.StopAsync();
        holder.ExplicitTokenSource.Dispose();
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
        var state = new BlockingPublishState();
        var holder = new ForwardingOptionsHolder { TokenToUse = default };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<BlockingPublishTransport>("default", t => t.AttachState(state));
                b.AddConsumer<ForwardingConsumer>();
            },
            s => s.AddSingleton(holder));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("tok", 1m));
        await state.PublishEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Cancelling Stop cancels the consume token, which must cancel the in-flight Publish that used default token.
        using var stopCts = new CancellationTokenSource();
        var stopTask = host.StopAsync(stopCts.Token);
        stopCts.Cancel();

        await state.PublishCancelled.Task.WaitAsync(TestAsync.SafetyTimeout);
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);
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
