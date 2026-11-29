using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Tests;

public sealed class RuntimeAdditionsTests
{
    private static MessageEnvelope RawValidEnvelope(
        string? messageId = null,
        string messageType = "orders.created",
        int schemaVersion = 1,
        string contentType = "application/json",
        string? correlationId = null,
        string? causationId = null,
        string? traceParent = null,
        string? tenantId = null,
        string? partitionKey = null,
        IReadOnlyDictionary<string, string>? headers = null,
        byte[]? body = null)
    {
        return new MessageEnvelope(
            MessageId: messageId ?? Guid.NewGuid().ToString("N"),
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: contentType,
            CreatedAtUtc: new DateTimeOffset(2026, 11, 29, 12, 0, 0, TimeSpan.Zero),
            CorrelationId: correlationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"orderId\":\"1\",\"amount\":5}"));
    }

    private sealed class RecordingConsumer(TaskCompletionSource<MessageEnvelope> tcs) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            tcs.TrySetResult(context.Envelope);
            return Task.CompletedTask;
        }
    }

    private sealed class OrderAndSentinelState
    {
        public ConcurrentQueue<string> Events { get; } = new();
        public TaskCompletionSource SentinelDone { get; } = TestAsync.NewTcs();
    }

    private sealed class OrderAndSentinelConsumer(OrderAndSentinelState state) : IConsumer<OrderCreated>, IConsumer<SentinelPing>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.Events.Enqueue($"consumer:{context.Message.OrderId}");
            return Task.CompletedTask;
        }

        public Task Consume(ConsumeContext<SentinelPing> context)
        {
            state.SentinelDone.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class ScopeToken : IAsyncDisposable
    {
        public Guid Id { get; } = Guid.NewGuid();
        public Action<Guid>? OnDisposed { get; set; }

        public ValueTask DisposeAsync()
        {
            OnDisposed?.Invoke(Id);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class PipelineProbe
    {
        public ConcurrentQueue<string> Events { get; } = new();
        public ConcurrentQueue<Guid> MiddlewareScopeIds { get; } = new();
        public ConcurrentQueue<Guid> ConsumerScopeIds { get; } = new();
        public ConcurrentQueue<Guid> DisposedScopeIds { get; } = new();
        public ConsumeContext? MiddlewareConsumeContext { get; set; }
        public ConsumeContext? ConsumerConsumeContext { get; set; }
        public Type? ObservedConsumerType { get; set; }
        public string? ObservedEndpointName { get; set; }
        public string? ObservedTransportName { get; set; }
        public IServiceProvider? ObservedServices { get; set; }
        public int TargetDisposedCount { get; set; } = 1;
        public TaskCompletionSource DisposedDone { get; } = TestAsync.NewTcs();
        public TaskCompletionSource ConsumerDone { get; } = TestAsync.NewTcs();
        public bool ShortCircuit { get; set; }
        public Exception? MiddlewareThrowBefore { get; set; }
        public Exception? MiddlewareThrowAfter { get; set; }
        public Exception? ConsumerThrow { get; set; }
        public bool RogueInvoked { get; set; }
        public bool MiddlewareSawConsumerException { get; set; }
        public TaskCompletionSource SentinelDone { get; } = TestAsync.NewTcs();
    }

    private sealed class OuterFirstMiddleware(PipelineProbe probe, ScopeToken token) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            token.OnDisposed = id =>
            {
                probe.DisposedScopeIds.Enqueue(id);
                if (probe.DisposedScopeIds.Count >= probe.TargetDisposedCount)
                {
                    probe.DisposedDone.TrySetResult();
                }
            };

            probe.MiddlewareScopeIds.Enqueue(token.Id);
            probe.MiddlewareConsumeContext = context.ConsumeContext;
            probe.ObservedConsumerType = context.ConsumerType;
            probe.ObservedEndpointName = context.EndpointName;
            probe.ObservedTransportName = context.TransportName;
            probe.ObservedServices = context.Services;

            probe.Events.Enqueue("outer1:before");
            if (probe.MiddlewareThrowBefore is not null)
            {
                throw probe.MiddlewareThrowBefore;
            }

            if (probe.ShortCircuit)
            {
                probe.Events.Enqueue("outer1:short-circuit");
                return;
            }

            try
            {
                await next();
            }
            catch
            {
                probe.MiddlewareSawConsumerException = true;
                throw;
            }

            if (probe.MiddlewareThrowAfter is not null)
            {
                throw probe.MiddlewareThrowAfter;
            }

            probe.Events.Enqueue("outer1:after");
        }
    }

    private sealed class OuterSecondMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            probe.Events.Enqueue("outer2:before");
            await next();
            probe.Events.Enqueue("outer2:after");
        }
    }

    private sealed class InnerFirstMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            probe.Events.Enqueue("inner1:before");
            await next();
            probe.Events.Enqueue("inner1:after");
        }
    }

    private sealed class InnerSecondMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            probe.Events.Enqueue("inner2:before");
            await next();
            probe.Events.Enqueue("inner2:after");
        }
    }

    private sealed class RogueMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            probe.RogueInvoked = true;
            return next();
        }
    }

    private abstract class AbstractMiddleware : IConsumeMiddleware
    {
        public abstract Task Invoke(ConsumeMiddlewareContext context, Func<Task> next);
    }

    private sealed class ProbedConsumer(PipelineProbe probe, ScopeToken token) : IConsumer<OrderCreated>, IConsumer<SentinelPing>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            probe.ConsumerScopeIds.Enqueue(token.Id);
            probe.ConsumerConsumeContext = context;
            probe.Events.Enqueue("consumer");
            if (probe.ConsumerThrow is not null)
            {
                throw probe.ConsumerThrow;
            }

            probe.ConsumerDone.TrySetResult();
            return Task.CompletedTask;
        }

        public Task Consume(ConsumeContext<SentinelPing> context)
        {
            probe.SentinelDone.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class BlockingMiddlewareState
    {
        public TaskCompletionSource Entered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource Cancelled { get; } = TestAsync.NewTcs();
        public TaskCompletionSource NeverReleased { get; } = TestAsync.NewTcs();
    }

    private sealed class BlockingMiddleware(BlockingMiddlewareState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            state.Entered.TrySetResult();
            try
            {
                await state.NeverReleased.Task.WaitAsync(context.ConsumeContext.CancellationToken);
            }
            catch (OperationCanceledException)
            {
                state.Cancelled.TrySetResult();
                throw;
            }

            await next();
        }
    }

    private sealed class NoOpOrderConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    private sealed class FailingStartTransport : IMessageTransport
    {
        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { PublisherConfirms = true };
        public ITransportPublisher Publisher { get; } = new DummyPub();
        public IEndpointProvisioner Provisioner { get; } = new DummyProv();

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("simulated-start-failure");

        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class DummyPub : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));
        }

        private sealed class DummyProv : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    private sealed class GatedStartTransport : IMessageTransport
    {
        public TaskCompletionSource StartEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource AllowStartComplete { get; } = TestAsync.NewTcs();

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { PublisherConfirms = true };
        public ITransportPublisher Publisher { get; } = new DummyPub();
        public IEndpointProvisioner Provisioner { get; } = new DummyProv();

        public async Task Start(string transportName, CancellationToken cancellationToken = default)
        {
            StartEntered.TrySetResult();
            await AllowStartComplete.Task.WaitAsync(cancellationToken);
        }

        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class DummyPub : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));
        }

        private sealed class DummyProv : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    private sealed class CrashOnceState
    {
        public int Attempts;
        public TaskCompletionSource Succeeded { get; } = TestAsync.NewTcs();
        public TaskCompletionSource SentinelDone { get; } = TestAsync.NewTcs();
        public bool WrapCrash { get; set; }
    }

    private sealed class CrashOnceConsumer(CrashOnceState state) : IConsumer<OrderCreated>, IConsumer<SentinelPing>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            var attempt = Interlocked.Increment(ref state.Attempts);
            if (attempt == 1)
            {
                if (state.WrapCrash)
                {
                    throw new InvalidOperationException("wrapped-crash", new SimulatedCrashException());
                }

                throw new SimulatedCrashException();
            }

            state.Succeeded.TrySetResult();
            return Task.CompletedTask;
        }

        public Task Consume(ConsumeContext<SentinelPing> context)
        {
            state.SentinelDone.TrySetResult();
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task EnvelopePublisher_ValidatesLikePublish()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.MaxMessageBodyBytes = 64;
            b.AddTransport<FakeTransport>("Primary", t =>
            {
                t.MutableCapabilities = new TransportCapabilities
                {
                    PublisherConfirms = true,
                    MaxHeaderCount = 3,
                };
                transport = t;
            });
        });

        var envPublisher = host.Services.GetRequiredService<ITransportEnvelopePublisher>();

        // Unknown transport throws ArgumentException even before start.
        await Assert.ThrowsAsync<ArgumentException>(() =>
            envPublisher.Publish("unknown", RawValidEnvelope()));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            envPublisher.Send("unknown", "orders", RawValidEnvelope()));

        // Before start -> InvalidOperationException.
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            envPublisher.Publish("Primary", RawValidEnvelope()));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            envPublisher.Send("Primary", "orders", RawValidEnvelope()));

        await host.StartAsync();

        // Null envelope / destination -> ArgumentNullException.
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            envPublisher.Publish("Primary", null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            envPublisher.Send("Primary", "orders", null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            envPublisher.Send("Primary", null!, RawValidEnvelope()));

        // Invalid destination regex -> ArgumentException before reaching transport.
        string[] invalidDestinations =
        [
            "",
            "   ",
            "UPPER",
            "a..b",
            "-leading",
            "trailing-",
            "bad/slash",
            "bad\nline",
            new string('a', 257),
        ];
        foreach (var badDest in invalidDestinations)
        {
            await Assert.ThrowsAsync<ArgumentException>(() =>
                envPublisher.Send("Primary", badDest, RawValidEnvelope()));
        }

        // Limits, control chars, content type, schema version, body size, reserved headers.
        var invalidEnvelopes = new[]
        {
            RawValidEnvelope(messageId: ""),
            RawValidEnvelope(messageId: "   "),
            RawValidEnvelope(messageId: new string('a', 129)),
            RawValidEnvelope(messageId: "bad\nid"),
            RawValidEnvelope(messageType: ""),
            RawValidEnvelope(messageType: "   "),
            RawValidEnvelope(messageType: new string('t', 257)),
            RawValidEnvelope(messageType: "bad\rtype"),
            RawValidEnvelope(schemaVersion: 0),
            RawValidEnvelope(schemaVersion: -1),
            RawValidEnvelope(contentType: ""),
            RawValidEnvelope(contentType: "   "),
            RawValidEnvelope(contentType: "not-a-mime-type"),
            RawValidEnvelope(contentType: "application/"),
            RawValidEnvelope(contentType: "/json"),
            RawValidEnvelope(contentType: "application/json; badparam"),
            RawValidEnvelope(contentType: "application/json\r\n"),
            RawValidEnvelope(correlationId: new string('c', 129)),
            RawValidEnvelope(correlationId: "c\nbad"),
            RawValidEnvelope(causationId: new string('c', 129)),
            RawValidEnvelope(causationId: "c\rbad"),
            RawValidEnvelope(tenantId: new string('t', 129)),
            RawValidEnvelope(tenantId: "t\nbad"),
            RawValidEnvelope(traceParent: new string('p', 257)),
            RawValidEnvelope(traceParent: "p\nbad"),
            RawValidEnvelope(partitionKey: new string('k', 257)),
            RawValidEnvelope(partitionKey: "k\rbad"),
            RawValidEnvelope(body: new byte[65]),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["k1"] = "v", ["k2"] = "v", ["k3"] = "v", ["k4"] = "v" }), // exceeds transport MaxHeaderCount=3
            RawValidEnvelope(headers: new Dictionary<string, string> { [""] = "v" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { [new string('k', 129)] = "v" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["bad\nkey"] = "v" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["k"] = new string('v', 4097) }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["k"] = "bad\r\nval" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["k"] = null! }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["aster-custom"] = "1" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["ASTER-UPPER"] = "1" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["traceparent"] = "00-abc" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["TraceParent"] = "00-abc" }),
            RawValidEnvelope(headers: new Dictionary<string, string> { ["TraceState"] = "v=1" }),
            new MessageEnvelope("id-1", "orders.created", 1, "application/json", DateTimeOffset.UtcNow, null, null, null, null, null, null!, new byte[1]),
        };

        foreach (var bad in invalidEnvelopes)
        {
            await Assert.ThrowsAnyAsync<ArgumentException>(() => envPublisher.Publish("Primary", bad));
            await Assert.ThrowsAnyAsync<ArgumentException>(() => envPublisher.Send("Primary", "orders", bad));
        }

        Assert.Empty(transport!.PublishedEnvelopes);

        // Valid publish & send with case-insensitive transport name and canonical tracestate header succeed and return raw TransportPublishResult.
        transport.ConfirmPublishes = false;
        transport.RouteSends = false;

        var validEnv = RawValidEnvelope(headers: new Dictionary<string, string>
        {
            ["custom-h"] = "ok",
            ["tracestate"] = "vendor=123",
        });

        var pubResult = await envPublisher.Publish("primary", validEnv);
        Assert.False(pubResult.Confirmed);

        var sendResult = await envPublisher.Send("primary", "orders_ep-1.v2", validEnv);
        Assert.False(sendResult.Confirmed);
        Assert.False(sendResult.Routed);
        Assert.Equal(2, transport.PublishedEnvelopes.Count);

        await host.StopAsync();

        // After stop -> InvalidOperationException.
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            envPublisher.Publish("Primary", validEnv));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            envPublisher.Send("Primary", "orders", validEnv));
    }

    [Fact]
    public async Task EnvelopeFactory_MatchesPublishEnvelope()
    {
        FakeTransport? transport = null;
        var fixedTime = new DateTimeOffset(2026, 11, 29, 14, 15, 16, TimeSpan.Zero);
        var fakeTime = new FakeTimeProvider(fixedTime);

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.MaxMessageBodyBytes = 128;
                b.AddTransport<FakeTransport>("default", t => transport = t);
                b.AddMessageContract<OrderCreated>();
            },
            s => s.AddSingleton<TimeProvider>(fakeTime));

        var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();

        // Works before bus starts and does not send anything.
        var msg = new OrderCreated("ORD-42", 123.45m);
        var options = new PublishOptions
        {
            MessageId = "fixed-msg-id-42",
            CorrelationId = "corr-42",
            CausationId = "cause-42",
            TenantId = "tenant-42",
            PartitionKey = "pk-42",
        };
        options.Headers["custom-a"] = "val-a";

        var created = factory.Create(msg, options);

        // Mutating caller options does not mutate created envelope.
        options.Headers["custom-a"] = "mutated";
        Assert.Equal("val-a", created.Headers["custom-a"]);

        // Now start host and publish with same options (restored) -> envelope matches identically.
        await host.StartAsync();

        var publishOptions = new PublishOptions
        {
            MessageId = "fixed-msg-id-42",
            CorrelationId = "corr-42",
            CausationId = "cause-42",
            TenantId = "tenant-42",
            PartitionKey = "pk-42",
        };
        publishOptions.Headers["custom-a"] = "val-a";

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(msg, publishOptions);

        var published = Assert.Single(transport!.PublishedEnvelopes);
        Assert.Equal(published.MessageId, created.MessageId);
        Assert.Equal(published.MessageType, created.MessageType);
        Assert.Equal(published.SchemaVersion, created.SchemaVersion);
        Assert.Equal(published.ContentType, created.ContentType);
        Assert.Equal(published.CreatedAtUtc, created.CreatedAtUtc);
        Assert.Equal(published.CorrelationId, created.CorrelationId);
        Assert.Equal(published.CausationId, created.CausationId);
        Assert.Equal(published.TraceParent, created.TraceParent);
        Assert.Equal(published.TenantId, created.TenantId);
        Assert.Equal(published.PartitionKey, created.PartitionKey);
        Assert.Equal(published.Headers, created.Headers);
        Assert.Equal(published.Body.ToArray(), created.Body.ToArray());

        // Auto-generated MessageId when options is null -> 32-char lowercase hex N.
        var autoEnv = factory.Create(msg);
        Assert.Equal(32, autoEnv.MessageId.Length);
        Assert.True(Guid.TryParseExact(autoEnv.MessageId, "N", out var parsed));
        Assert.Equal(autoEnv.MessageId.ToLowerInvariant(), autoEnv.MessageId);
#if NET9_0_OR_GREATER
        Assert.Equal(7, parsed.Version);
#else
        _ = parsed;
#endif

        // Validation matches Publish: null, unattributed, conflicting CLR type, oversized body, reserved headers, limits.
        Assert.Throws<ArgumentNullException>(() => factory.Create(null!));
        Assert.Throws<ArgumentException>(() => factory.Create(new UnattributedMessage("x")));
        Assert.Throws<ArgumentException>(() => factory.Create(new DuplicateOrderCreated("dup")));
        Assert.Throws<ArgumentException>(() => factory.Create(new OrderCreated(new string('X', 200), 1m)));

        var reservedOpts = new PublishOptions();
        reservedOpts.Headers["aster-bad"] = "1";
        Assert.Throws<ArgumentException>(() => factory.Create(msg, reservedOpts));

        await host.StopAsync();
    }

    [Fact]
    public async Task ConsumeMiddleware_OrderAndScope()
    {
        var probe = new PipelineProbe { TargetDisposedCount = 2 };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<ProbedConsumer>();
                b.ConfigureEndpoint<ProbedConsumer>(e =>
                {
                    e.Name = "probed-ep";
                    e.ConcurrentMessageLimit = 1;
                });

                // Deliberately register Innermost BEFORE Outer to prove Innermost always runs closest to consumer.
                b.UseConsumeMiddleware<InnerFirstMiddleware>(ConsumeMiddlewarePosition.Innermost);
                b.UseConsumeMiddleware<OuterFirstMiddleware>();
                b.UseConsumeMiddleware<InnerSecondMiddleware>(ConsumeMiddlewarePosition.Innermost);
                b.UseConsumeMiddleware<OuterSecondMiddleware>(ConsumeMiddlewarePosition.Outer);
            },
            s =>
            {
                s.AddSingleton(probe);
                s.AddScoped<ScopeToken>();
                // Register a rogue IConsumeMiddleware directly in DI — runtime must NOT invoke it.
                s.AddScoped<IConsumeMiddleware, RogueMiddleware>();
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("m1", 10m));
        await publisher.Publish(new OrderCreated("m2", 20m));
        await publisher.Publish(new SentinelPing("done"));

        await probe.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
        await probe.DisposedDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Verify exact execution order: outer1 -> outer2 -> inner1 -> inner2 -> consumer -> unwind.
        var expectedOneMessage = new[]
        {
            "outer1:before",
            "outer2:before",
            "inner1:before",
            "inner2:before",
            "consumer",
            "inner2:after",
            "inner1:after",
            "outer2:after",
            "outer1:after",
        };
        Assert.Equal([.. expectedOneMessage, .. expectedOneMessage], probe.Events.ToArray());

        // Verify metadata and same ConsumeContext instance.
        Assert.NotNull(probe.MiddlewareConsumeContext);
        Assert.Same(probe.MiddlewareConsumeContext, probe.ConsumerConsumeContext);
        Assert.Equal(typeof(ProbedConsumer), probe.ObservedConsumerType);
        Assert.Equal("probed-ep", probe.ObservedEndpointName);
        Assert.Equal("default", probe.ObservedTransportName);
        Assert.NotNull(probe.ObservedServices);

        // Verify scoped lifetime shared within each message, distinct across messages, and disposed.
        var mwScopes = probe.MiddlewareScopeIds.ToArray();
        var consumerScopes = probe.ConsumerScopeIds.ToArray();
        var disposedScopes = probe.DisposedScopeIds.ToArray();
        Assert.Equal(2, mwScopes.Length);
        Assert.Equal(mwScopes, consumerScopes);
        Assert.NotEqual(mwScopes[0], mwScopes[1]);
        Assert.Equal(mwScopes, disposedScopes);

        // Rogue DI middleware was never invoked.
        Assert.False(probe.RogueInvoked);

        await host.StopAsync();
    }

    [Fact]
    public async Task ConsumeMiddleware_ShortCircuit_SkipsConsumerAndAcks()
    {
        var probe = new PipelineProbe { ShortCircuit = true, TargetDisposedCount = 1 };
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<ProbedConsumer>();
                b.ConfigureEndpoint<ProbedConsumer>(e => e.ConcurrentMessageLimit = 1);
                b.UseConsumeMiddleware<OuterFirstMiddleware>();
            },
            s =>
            {
                s.AddSingleton(probe);
                s.AddScoped<ScopeToken>();
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("dup", 1m));
        await publisher.Publish(new SentinelPing("s"));

        await probe.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
        await probe.DisposedDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(["outer1:before", "outer1:short-circuit"], probe.Events.ToArray());
        Assert.Empty(probe.ConsumerScopeIds);
        Assert.Empty(transport!.GetDeadLetters("probed"));

        await host.StopAsync();
    }

    [Fact]
    public async Task ConsumeMiddleware_NotInvokedWhenEnvelopeInvalidOrUndeserializable()
    {
        var probe = new PipelineProbe();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<ProbedConsumer>();
                b.ConfigureEndpoint<ProbedConsumer>(e => e.ConcurrentMessageLimit = 1);
                b.UseConsumeMiddleware<OuterFirstMiddleware>();
            },
            s =>
            {
                s.AddSingleton(probe);
                s.AddScoped<ScopeToken>();
            });

        await host.StartAsync();

        // Bad JSON and wrong content type should fail before scope/middleware.
        await transport!.Publisher.Send(
            RawValidEnvelope(body: Encoding.UTF8.GetBytes("{broken-json")),
            "probed");
        await transport.Publisher.Send(
            RawValidEnvelope(contentType: "application/xml"),
            "probed");

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new SentinelPing("s"));
        await probe.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Empty(probe.Events);
        Assert.Equal(2, transport.GetDeadLetters("probed").Count);
        Assert.All(transport.GetDeadLetters("probed"), dl => Assert.Equal("rejected", dl.Reason));

        await host.StopAsync();
    }

    [Fact]
    public async Task ConsumeMiddleware_ExceptionFollowsAckContract()
    {
        // 1. Middleware throws regular exception -> dead-lettered once as consumer-faulted, scope disposed.
        {
            var probe = new PipelineProbe
            {
                MiddlewareThrowBefore = new InvalidOperationException("mw-before-boom"),
                TargetDisposedCount = 1,
            };
            InMemoryTransport? transport = null;

            using var host = HostFactory.CreateHost(
                b =>
                {
                    b.AddTransport<InMemoryTransport>("default", t => transport = t);
                    b.AddConsumer<ProbedConsumer>();
                    b.ConfigureEndpoint<ProbedConsumer>(e => e.ConcurrentMessageLimit = 1);
                    b.UseConsumeMiddleware<OuterFirstMiddleware>();
                },
                s =>
                {
                    s.AddSingleton(probe);
                    s.AddScoped<ScopeToken>();
                });

            await host.StartAsync();

            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreated("mw-fail", 1m));
            await publisher.Publish(new SentinelPing("s"));

            await probe.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
            await probe.DisposedDone.Task.WaitAsync(TestAsync.SafetyTimeout);

            var dl = Assert.Single(transport!.GetDeadLetters("probed"));
            Assert.Equal("consumer-faulted", dl.Reason);
            Assert.Equal(typeof(InvalidOperationException).FullName, dl.ExceptionType);
            Assert.Single(probe.MiddlewareScopeIds);
            Assert.Empty(probe.ConsumerScopeIds);

            await host.StopAsync();
        }

        // 2. Middleware throws MessageRejectedException -> dead-lettered as rejected.
        {
            var probe = new PipelineProbe
            {
                MiddlewareThrowAfter = new MessageRejectedException("mw-reject"),
                TargetDisposedCount = 1,
            };
            InMemoryTransport? transport = null;

            using var host = HostFactory.CreateHost(
                b =>
                {
                    b.AddTransport<InMemoryTransport>("default", t => transport = t);
                    b.AddConsumer<ProbedConsumer>();
                    b.ConfigureEndpoint<ProbedConsumer>(e => e.ConcurrentMessageLimit = 1);
                    b.UseConsumeMiddleware<OuterFirstMiddleware>();
                },
                s =>
                {
                    s.AddSingleton(probe);
                    s.AddScoped<ScopeToken>();
                });

            await host.StartAsync();

            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreated("mw-reject", 1m));
            await publisher.Publish(new SentinelPing("s"));

            await probe.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
            await probe.DisposedDone.Task.WaitAsync(TestAsync.SafetyTimeout);

            var dl = Assert.Single(transport!.GetDeadLetters("probed"));
            Assert.Equal("rejected", dl.Reason);
            Assert.Equal(typeof(MessageRejectedException).FullName, dl.ExceptionType);

            await host.StopAsync();
        }

        // 3. Consumer throws -> middleware observes it and rethrows -> dead-lettered as consumer-faulted.
        {
            var probe = new PipelineProbe
            {
                ConsumerThrow = new ApplicationException("consumer-boom"),
                TargetDisposedCount = 1,
            };
            InMemoryTransport? transport = null;

            using var host = HostFactory.CreateHost(
                b =>
                {
                    b.AddTransport<InMemoryTransport>("default", t => transport = t);
                    b.AddConsumer<ProbedConsumer>();
                    b.ConfigureEndpoint<ProbedConsumer>(e => e.ConcurrentMessageLimit = 1);
                    b.UseConsumeMiddleware<OuterFirstMiddleware>();
                },
                s =>
                {
                    s.AddSingleton(probe);
                    s.AddScoped<ScopeToken>();
                });

            await host.StartAsync();

            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreated("consumer-fail", 1m));
            await publisher.Publish(new SentinelPing("s"));

            await probe.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
            await probe.DisposedDone.Task.WaitAsync(TestAsync.SafetyTimeout);

            Assert.True(probe.MiddlewareSawConsumerException);
            var dl = Assert.Single(transport!.GetDeadLetters("probed"));
            Assert.Equal("consumer-faulted", dl.Reason);
            Assert.Equal(typeof(ApplicationException).FullName, dl.ExceptionType);

            await host.StopAsync();
        }

        // 4. Middleware cancelled on Stop -> abandoned, not dead-lettered.
        {
            var state = new BlockingMiddlewareState();
            InMemoryTransport? transport = null;

            using var host = HostFactory.CreateHost(
                b =>
                {
                    b.AddTransport<InMemoryTransport>("default", t => transport = t);
                    b.AddConsumer<NoOpOrderConsumer>();
                    b.UseConsumeMiddleware<BlockingMiddleware>();
                },
                s => s.AddSingleton(state));

            await host.StartAsync();

            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreated("cancel-mw", 1m));
            await state.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);

            using var stopCts = new CancellationTokenSource();
            var stopTask = host.StopAsync(stopCts.Token);
            stopCts.Cancel();

            await state.Cancelled.Task.WaitAsync(TestAsync.SafetyTimeout);
            await stopTask.WaitAsync(TestAsync.SafetyTimeout);

            Assert.Empty(transport!.GetDeadLetters("no-op-order"));
        }
    }

    [Fact]
    public void ConsumeMiddleware_InvalidRegistrations_FailFast()
    {
        var services1 = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services1.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.UseConsumeMiddleware<OuterFirstMiddleware>();
                b.UseConsumeMiddleware<OuterFirstMiddleware>();
            }));

        var services2 = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services2.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.UseConsumeMiddleware<AbstractMiddleware>();
            }));

        var services3 = new ServiceCollection();
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            services3.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.UseConsumeMiddleware<OuterFirstMiddleware>((ConsumeMiddlewarePosition)99);
            }));
    }

    [Fact]
    public async Task BusState_WhenStarted()
    {
        // 1. Normal lifecycle: Created -> Starting -> Started -> Stopped.
        {
            GatedStartTransport? transport = null;

            using var host = HostFactory.CreateHost(b =>
                b.AddTransport<GatedStartTransport>("default", t => transport = t));

            var busState = host.Services.GetRequiredService<IMessageBusState>();
            Assert.False(busState.IsStarted);

            // Waiter with cancelled token cancels only itself, does not poison gate.
            using var waiterCts = new CancellationTokenSource();
            var cancelledWaiter = busState.WhenStarted(waiterCts.Token);
            Assert.False(cancelledWaiter.IsCompleted);
            waiterCts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelledWaiter.WaitAsync(TestAsync.SafetyTimeout));

            // Second waiter waits across Starting until Started.
            var startedWaiter = busState.WhenStarted();
            Assert.False(startedWaiter.IsCompleted);

            var startTask = host.StartAsync();
            await transport!.StartEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
            Assert.False(busState.IsStarted);
            Assert.False(startedWaiter.IsCompleted);

            transport.AllowStartComplete.TrySetResult();
            await startTask.WaitAsync(TestAsync.SafetyTimeout);

            await startedWaiter.WaitAsync(TestAsync.SafetyTimeout);
            Assert.True(busState.IsStarted);
            Assert.True(busState.WhenStarted().IsCompletedSuccessfully);

            await host.StopAsync();
            Assert.False(busState.IsStarted);

            // After stop, WhenStarted does not falsely report started.
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                busState.WhenStarted().WaitAsync(TestAsync.SafetyTimeout));
        }

        // 2. Startup failure unblocks pending WhenStarted waiters without hanging.
        {
            using var host = HostFactory.CreateHost(b =>
                b.AddTransport<FailingStartTransport>("default"));

            var busState = host.Services.GetRequiredService<IMessageBusState>();
            var waiter = busState.WhenStarted();
            Assert.False(waiter.IsCompleted);

            await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
            Assert.False(busState.IsStarted);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter.WaitAsync(TestAsync.SafetyTimeout));
        }
    }

    [Theory]
    [InlineData("aster-custom")]
    [InlineData("ASTER-UPPER")]
    [InlineData("Aster-Schema-Version")]
    [InlineData("traceparent")]
    [InlineData("TraceParent")]
    [InlineData("TRACEPARENT")]
    [InlineData("tracestate")]
    [InlineData("TraceState")]
    [InlineData("TRACESTATE")]
    public async Task ReservedHeaders_RejectedOnEveryTransport(string reservedHeader)
    {
        FakeTransport? fakeTransport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<InMemoryTransport>("mem");
            b.AddTransport<FakeTransport>("fake", t => fakeTransport = t);
            b.UseDefaultTransport("mem");
        });

        await host.StartAsync();

        var bus = host.Services.GetRequiredService<IMessageBusProvider>();
        var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();

        var pubOpts = new PublishOptions();
        pubOpts.Headers[reservedHeader] = "val";

        var sendOpts = new SendOptions();
        sendOpts.Headers[reservedHeader] = "val";

        // Factory rejects.
        Assert.Throws<ArgumentException>(() => factory.Create(new OrderCreated("1", 1m), pubOpts));

        // Both transports reject on Publish and Send before reaching transport.
        foreach (var transportName in new[] { "mem", "fake" })
        {
            var pub = bus.GetPublishEndpoint(transportName);
            await Assert.ThrowsAsync<ArgumentException>(() => pub.Publish(new OrderCreated("1", 1m), pubOpts));

            var sendProvider = bus.GetSendEndpointProvider(transportName);
            var sendEp = await sendProvider.GetSendEndpoint(new EndpointAddress("orders"));
            await Assert.ThrowsAsync<ArgumentException>(() => sendEp.Send(new OrderCreated("1", 1m), sendOpts));
        }

        Assert.Empty(fakeTransport!.PublishedEnvelopes);

        await host.StopAsync();
    }

    [Fact]
    public async Task SimulatedCrash_ThroughRuntimeInMemory_RedeliversWithoutDeadLetter()
    {
        var state = new CrashOnceState();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<CrashOnceConsumer>();
                b.ConfigureEndpoint<CrashOnceConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("crash-1", 10m));

        await state.Succeeded.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(2, Volatile.Read(ref state.Attempts));
        Assert.Empty(transport!.GetDeadLetters("crash-once"));

        await host.StopAsync();
    }

    [Fact]
    public async Task SimulatedCrash_WrappedInInnerException_ThroughRuntimeInMemory_DeadLettersWithoutRedelivery()
    {
        var state = new CrashOnceState { WrapCrash = true };
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<CrashOnceConsumer>();
                b.ConfigureEndpoint<CrashOnceConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("wrap-1", 10m));
        await publisher.Publish(new SentinelPing("s"));

        await state.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref state.Attempts));
        var dl = Assert.Single(transport!.GetDeadLetters("crash-once"));
        Assert.Equal("consumer-faulted", dl.Reason);
        Assert.Equal(typeof(InvalidOperationException).FullName, dl.ExceptionType);

        await host.StopAsync();
    }

    private sealed class DiBeforeOuterMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            probe.Events.Enqueue("di-before-outer:before");
            await next();
            probe.Events.Enqueue("di-before-outer:after");
        }
    }

    private sealed class DiAfterOuterMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            probe.Events.Enqueue("di-after-outer:before");
            await next();
            probe.Events.Enqueue("di-after-outer:after");
        }
    }

    private sealed class DiBeforeInnerMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            probe.Events.Enqueue("di-before-inner:before");
            await next();
            probe.Events.Enqueue("di-before-inner:after");
        }
    }

    private sealed class DiAfterInnerMiddleware(PipelineProbe probe) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            if (context.ConsumeContext.Envelope.MessageType == "sentinel.ping")
            {
                await next();
                return;
            }

            probe.Events.Enqueue("di-after-inner:before");
            await next();
            probe.Events.Enqueue("di-after-inner:after");
        }
    }

    [Fact]
    public async Task AddAsterConsumeMiddleware_BeforeAndAfterAddAsterMessaging_MergesOrderAndDeduplicates()
    {
        var probe = new PipelineProbe { TargetDisposedCount = 1 };

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton(probe);
        builder.Services.AddScoped<ScopeToken>();

        // Register via DI BEFORE AddAsterMessaging (including innermost before outer and a duplicate).
        builder.Services.AddAsterConsumeMiddleware<DiBeforeInnerMiddleware>(ConsumeMiddlewarePosition.Innermost);
        builder.Services.AddAsterConsumeMiddleware<DiBeforeOuterMiddleware>();
        builder.Services.AddAsterConsumeMiddleware<DiBeforeInnerMiddleware>(ConsumeMiddlewarePosition.Outer); // duplicate -> ignored

        builder.Services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
            b.AddConsumer<ProbedConsumer>();
            b.ConfigureEndpoint<ProbedConsumer>(e => e.ConcurrentMessageLimit = 1);
            b.UseConsumeMiddleware<InnerFirstMiddleware>(ConsumeMiddlewarePosition.Innermost);
            b.UseConsumeMiddleware<OuterFirstMiddleware>();
        });

        // Register via DI AFTER AddAsterMessaging (including duplicates of builder & earlier DI types).
        builder.Services.AddAsterConsumeMiddleware<OuterFirstMiddleware>(ConsumeMiddlewarePosition.Innermost); // duplicate of builder -> ignored
        builder.Services.AddAsterConsumeMiddleware<DiAfterOuterMiddleware>();
        builder.Services.AddAsterConsumeMiddleware<DiAfterInnerMiddleware>(ConsumeMiddlewarePosition.Innermost);
        builder.Services.AddAsterConsumeMiddleware<DiAfterOuterMiddleware>(); // duplicate -> ignored

        using var host = builder.Build();
        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("merge-1", 10m));
        await publisher.Publish(new SentinelPing("s"));

        await probe.SentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);
        await probe.DisposedDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Expected order: builder Outer -> DI Outer -> builder Innermost -> DI Innermost -> Consumer -> unwind.
        string[] expected =
        [
            "outer1:before",
            "di-before-outer:before",
            "di-after-outer:before",
            "inner1:before",
            "di-before-inner:before",
            "di-after-inner:before",
            "consumer",
            "di-after-inner:after",
            "di-before-inner:after",
            "inner1:after",
            "di-after-outer:after",
            "di-before-outer:after",
            "outer1:after",
        ];
        Assert.Equal(expected, probe.Events.ToArray());

        await host.StopAsync();
    }

    [Fact]
    public void AddAsterConsumeMiddleware_InvalidArguments_Throw()
    {
        IServiceCollection nullServices = null!;
        Assert.Throws<ArgumentNullException>(() => nullServices.AddAsterConsumeMiddleware<OuterFirstMiddleware>());

        var services = new ServiceCollection();
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            services.AddAsterConsumeMiddleware<OuterFirstMiddleware>((ConsumeMiddlewarePosition)42));
        Assert.Throws<ArgumentException>(() =>
            services.AddAsterConsumeMiddleware<AbstractMiddleware>());
    }

    [Fact]
    public async Task BusState_GetTransportCapabilities_ReturnsCapabilitiesWhenStarted_ThrowsOtherwise()
    {
        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FakeTransport>("Primary", t =>
            {
                t.MutableCapabilities = new TransportCapabilities
                {
                    PublisherConfirms = true,
                    Durable = true,
                    MaxHeaderCount = 16,
                };
            });
            b.AddTransport<FakeTransport>("NoConfirm", t =>
            {
                t.MutableCapabilities = new TransportCapabilities
                {
                    PublisherConfirms = false,
                };
            });
            b.UseDefaultTransport("Primary");
        });

        var busState = host.Services.GetRequiredService<IMessageBusState>();

        // Unknown / blank names throw ArgumentException even before start.
        Assert.Throws<ArgumentException>(() => busState.GetTransportCapabilities("unknown"));
        Assert.Throws<ArgumentException>(() => busState.GetTransportCapabilities(""));
        Assert.Throws<ArgumentException>(() => busState.GetTransportCapabilities("   "));
        Assert.Throws<ArgumentException>(() => busState.GetTransportCapabilities(null!));

        // Known transport before start throws InvalidOperationException.
        Assert.Throws<InvalidOperationException>(() => busState.GetTransportCapabilities("Primary"));
        Assert.Throws<InvalidOperationException>(() => busState.GetTransportCapabilities("primary"));

        await host.StartAsync();

        var primaryCaps = busState.GetTransportCapabilities("Primary");
        Assert.True(primaryCaps.PublisherConfirms);
        Assert.True(primaryCaps.Durable);
        Assert.Equal(16, primaryCaps.MaxHeaderCount);

        // Case-insensitive lookup works.
        var primaryCapsLower = busState.GetTransportCapabilities("primary");
        Assert.Same(primaryCaps, primaryCapsLower);

        var noConfirmCaps = busState.GetTransportCapabilities("noconfirm");
        Assert.False(noConfirmCaps.PublisherConfirms);

        // Unknown transport still throws ArgumentException when started.
        Assert.Throws<ArgumentException>(() => busState.GetTransportCapabilities("missing"));

        await host.StopAsync();

        // After stop throws InvalidOperationException.
        Assert.Throws<InvalidOperationException>(() => busState.GetTransportCapabilities("Primary"));
    }

    private sealed class NotReadyThrowingTransport : IMessageTransport
    {
        public bool ThrowAsync { get; set; }

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
        };

        public ITransportPublisher Publisher => new ThrowingPublisher(this);
        public IEndpointProvisioner Provisioner { get; } = new NoOpProv();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class ThrowingPublisher(NotReadyThrowingTransport owner) : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                owner.ThrowAsync
                    ? Task.FromException<TransportPublishResult>(new InvalidOperationException("transport-stopping"))
                    : throw new InvalidOperationException("transport-not-ready");

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                owner.ThrowAsync
                    ? Task.FromException<TransportPublishResult>(new InvalidOperationException("transport-stopping"))
                    : throw new InvalidOperationException("transport-not-ready");
        }

        private sealed class NoOpProv : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    [Fact]
    public async Task EnvelopePublisher_WrapsTransportInvalidOperationExceptionAsTransportUnavailableException()
    {
        NotReadyThrowingTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<NotReadyThrowingTransport>("default", t => transport = t);
            b.AddMessageContract<OrderCreated>();
        });

        await host.StartAsync();

        var envPublisher = host.Services.GetRequiredService<ITransportEnvelopePublisher>();
        var pubEndpoint = host.Services.GetRequiredService<IPublishEndpoint>();
        var sendProvider = host.Services.GetRequiredService<ISendEndpointProvider>();
        var sendEndpoint = await sendProvider.GetSendEndpoint(new EndpointAddress("orders"));

        foreach (var throwAsync in new[] { false, true })
        {
            transport!.ThrowAsync = throwAsync;

            // ITransportEnvelopePublisher wraps transport-not-ready InvalidOperationException into TransportUnavailableException.
            var pubEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                envPublisher.Publish("default", RawValidEnvelope()));
            Assert.IsType<InvalidOperationException>(pubEx.InnerException);

            var sendEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                envPublisher.Send("default", "orders", RawValidEnvelope()));
            Assert.IsType<InvalidOperationException>(sendEx.InnerException);

            // Public IPublishEndpoint / ISendEndpoint keep Phase 3 InvalidOperationException contract unchanged.
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                pubEndpoint.Publish(new OrderCreated("o1", 1m)));
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                sendEndpoint.Send(new OrderCreated("o1", 1m)));
        }

        await host.StopAsync();
    }

    private sealed class UnavailableThrowingTransport : IMessageTransport
    {
        public bool ThrowAsync { get; set; }
        public TransportUnavailableException ExceptionToThrow { get; set; } = new("broker-down");

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
        };

        public ITransportPublisher Publisher => new ThrowingPublisher(this);
        public IEndpointProvisioner Provisioner { get; } = new NoOpProv();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class ThrowingPublisher(UnavailableThrowingTransport owner) : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                owner.ThrowAsync
                    ? Task.FromException<TransportPublishResult>(owner.ExceptionToThrow)
                    : throw owner.ExceptionToThrow;

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                owner.ThrowAsync
                    ? Task.FromException<TransportPublishResult>(owner.ExceptionToThrow)
                    : throw owner.ExceptionToThrow;
        }

        private sealed class NoOpProv : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    [Fact]
    public async Task EnvelopePublisher_PassesThroughTransportUnavailableExceptionUnwrapped()
    {
        UnavailableThrowingTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<UnavailableThrowingTransport>("default", t => transport = t);
            b.AddMessageContract<OrderCreated>();
        });

        await host.StartAsync();

        var envPublisher = host.Services.GetRequiredService<ITransportEnvelopePublisher>();

        foreach (var throwAsync in new[] { false, true })
        {
            var expected = new TransportUnavailableException($"disconnected-{throwAsync}");
            transport!.ThrowAsync = throwAsync;
            transport.ExceptionToThrow = expected;

            var pubEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                envPublisher.Publish("default", RawValidEnvelope()));
            Assert.Same(expected, pubEx);

            var sendEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                envPublisher.Send("default", "orders", RawValidEnvelope()));
            Assert.Same(expected, sendEx);
        }

        await host.StopAsync();
    }
}

[Collection("Activity")]
public sealed class TraceStateActivityTests
{
    private sealed class RecordingConsumer(TaskCompletionSource<MessageEnvelope> tcs) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            tcs.TrySetResult(context.Envelope);
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task TraceState_Propagated()
    {
        var receivedTcs = TestAsync.NewTcs<MessageEnvelope>();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<RecordingConsumer>();
            },
            s => s.AddSingleton(receivedTcs));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
        var envPublisher = host.Services.GetRequiredService<ITransportEnvelopePublisher>();

        var previous = Activity.Current;
        try
        {
            // 1. W3C Activity with TraceStateString -> propagated on Publish, Factory, and round-tripped through ITransportEnvelopePublisher.
            using (var w3c = new Activity("test-tracestate"))
            {
                w3c.SetIdFormat(ActivityIdFormat.W3C);
                w3c.TraceStateString = "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE";
                w3c.Start();

                var factoryEnv = factory.Create(new OrderCreated("ts-factory", 1m));
                Assert.Equal(w3c.Id, factoryEnv.TraceParent);
                Assert.Equal("rojo=00f067aa0ba902b7,congo=t61rcWkgMzE", factoryEnv.Headers["tracestate"]);

                var rawResult = await envPublisher.Publish("default", factoryEnv);
                Assert.True(rawResult.Confirmed);
                Assert.True(rawResult.Routed);

                var delivered = await receivedTcs.Task.WaitAsync(TestAsync.SafetyTimeout);
                Assert.Equal(w3c.Id, delivered.TraceParent);
                Assert.Equal("rojo=00f067aa0ba902b7,congo=t61rcWkgMzE", delivered.Headers["tracestate"]);

                w3c.Stop();
            }

            // 2. W3C Activity without TraceStateString -> no tracestate header.
            using (var w3cNoState = new Activity("test-no-tracestate"))
            {
                w3cNoState.SetIdFormat(ActivityIdFormat.W3C);
                w3cNoState.Start();

                var env = factory.Create(new OrderCreated("ts-empty", 2m));
                Assert.Equal(w3cNoState.Id, env.TraceParent);
                Assert.False(env.Headers.ContainsKey("tracestate"));

                w3cNoState.Stop();
            }

            // 3. Hierarchical Activity -> neither TraceParent nor tracestate populated.
            using (var hierarchical = new Activity("test-hier-tracestate"))
            {
                hierarchical.SetIdFormat(ActivityIdFormat.Hierarchical);
                hierarchical.TraceStateString = "ignored=1";
                hierarchical.Start();

                var env = factory.Create(new OrderCreated("ts-hier", 3m));
                Assert.Null(env.TraceParent);
                Assert.False(env.Headers.ContainsKey("tracestate"));

                hierarchical.Stop();
            }

            // 4. No Activity -> neither TraceParent nor tracestate populated.
            Activity.Current = null;
            var noActEnv = factory.Create(new OrderCreated("ts-none", 4m));
            Assert.Null(noActEnv.TraceParent);
            Assert.False(noActEnv.Headers.ContainsKey("tracestate"));
        }
        finally
        {
            Activity.Current = previous;
        }

        // Also confirm IPublishEndpoint.Publish propagates TraceStateString directly.
        var directReceived = TestAsync.NewTcs<MessageEnvelope>();
        using var host2 = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<RecordingConsumer>();
            },
            s => s.AddSingleton(directReceived));

        await host2.StartAsync();
        var pub2 = host2.Services.GetRequiredService<IPublishEndpoint>();

        var prev2 = Activity.Current;
        try
        {
            using var act = new Activity("direct-publish-ts");
            act.SetIdFormat(ActivityIdFormat.W3C);
            act.TraceStateString = "vendor=abc";
            act.Start();

            await pub2.Publish(new OrderCreated("direct", 5m));
            act.Stop();

            var delivered2 = await directReceived.Task.WaitAsync(TestAsync.SafetyTimeout);
            Assert.Equal("vendor=abc", delivered2.Headers["tracestate"]);
        }
        finally
        {
            Activity.Current = prev2;
        }

        await host2.StopAsync();
        await host.StopAsync();
    }
}
