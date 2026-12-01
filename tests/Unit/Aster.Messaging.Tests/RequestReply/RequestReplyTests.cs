using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Text;
using Aster.Messaging.Tests.Reliability;
using Aster.Messaging.Tests.Telemetry;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Tests.RequestReply;

[Collection(ActivityTestGroup.Name)]
public sealed class RequestReplyTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [AsterMessage("rr.ping", 1)]
    public sealed record PingRequest(string Key, string? Note = null);

    [AsterMessage("rr.pong", 1)]
    public sealed record PongResponse(string Key, string? Note = null);

    [AsterMessage("rr.alt", 1)]
    public sealed record AltResponse(string Key);

    [AsterMessage("rr.huge", 1)]
    public sealed record HugeResponse(string Payload);

    private sealed class EchoPingConsumer(Func<ConsumeContext<PingRequest>, Task>? customBehavior = null)
        : IConsumer<PingRequest>
    {
        public Task Consume(ConsumeContext<PingRequest> context) =>
            customBehavior is not null
                ? customBehavior(context)
                : context.Respond(new PongResponse(context.Message.Key, context.Message.Note), context.CancellationToken);
    }

    private sealed class RecordingPaymentsConsumer(ConcurrentQueue<MessageEnvelope> received, TaskCompletionSource sentinelDone)
        : IConsumer<PongResponse>, IConsumer<SentinelPing>
    {
        public Task Consume(ConsumeContext<PongResponse> context)
        {
            received.Enqueue(context.Envelope);
            return Task.CompletedTask;
        }

        public Task Consume(ConsumeContext<SentinelPing> context)
        {
            sentinelDone.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class PostNextThrowMiddleware(Func<bool> shouldThrow) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next().ConfigureAwait(false);
            if (shouldThrow())
            {
                throw new InvalidOperationException("Simulated commit failure after handler.");
            }
        }
    }

    private sealed class ReplyBehaviorTransport : IMessageTransport, ITransportHealthProbe
    {
        private readonly PlainScriptedTransport _inner = new();

        public ReplyBehaviorTransport()
        {
            _inner.MutableCapabilities = new TransportCapabilities
            {
                PublisherConfirms = true,
                NativeDeadLettering = true,
                ConcurrentConsumers = true,
                TemporaryEndpoints = true,
                MessagingSystem = "aster_test",
            };
        }

        public TransportCapabilities MutableCapabilities
        {
            get => _inner.MutableCapabilities;
            set => _inner.MutableCapabilities = value;
        }

        public Func<MessageEnvelope, string, CancellationToken, Task<TransportPublishResult>>? OnSend { get; set; }

        public Func<TransportHealth> HealthBehavior { get; set; } =
            static () => new TransportHealth(TransportHealthStatus.Healthy, "healthy");

        public ConcurrentQueue<string> LifecycleEvents { get; } = new();

        public ITransportCapabilities Capabilities => _inner.Capabilities;

        public ITransportPublisher Publisher => new DelegatingPublisher(this, _inner.Publisher);

        public IEndpointProvisioner Provisioner => new DelegatingProvisioner(this, _inner.Provisioner);

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            new DelegatingConsumer(this, _inner.CreateConsumer(endpoint, handler));

        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        public Task<DeliveryOutcome> Deliver(TransportMessage message) => _inner.Deliver(message);

        public TransportHealth GetHealth() => HealthBehavior();

        private sealed class DelegatingProvisioner(ReplyBehaviorTransport owner, IEndpointProvisioner inner) : IEndpointProvisioner
        {
            public async Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default)
            {
                await inner.Provision(endpoint, cancellationToken).ConfigureAwait(false);
                owner.LifecycleEvents.Enqueue("provision:" + endpoint.Name);
            }
        }

        private sealed class DelegatingConsumer(ReplyBehaviorTransport owner, ITransportConsumer inner) : ITransportConsumer
        {
            public EndpointDefinition Endpoint => inner.Endpoint;

            public async Task Start(CancellationToken cancellationToken = default)
            {
                await inner.Start(cancellationToken).ConfigureAwait(false);
                owner.LifecycleEvents.Enqueue("start-consumer:" + inner.Endpoint.Name);
            }

            public async Task Stop(CancellationToken cancellationToken = default)
            {
                owner.LifecycleEvents.Enqueue("stop-consumer:" + inner.Endpoint.Name);
                await inner.Stop(cancellationToken).ConfigureAwait(false);
            }

            public ValueTask DisposeAsync() => inner.DisposeAsync();
        }

        private sealed class DelegatingPublisher(ReplyBehaviorTransport owner, ITransportPublisher inner) : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                inner.Publish(envelope, cancellationToken);

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                owner.OnSend is not null
                    ? owner.OnSend(envelope, destination, cancellationToken)
                    : inner.Send(envelope, destination, cancellationToken);
        }
    }

    private sealed class AsyncCapturingLoggerProvider : ILoggerProvider
    {
        private readonly object _gate = new();
        private readonly ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> _records = new();
        private readonly List<(Func<(LogLevel Level, EventId EventId, string Message), bool> Predicate, TaskCompletionSource<(LogLevel Level, EventId EventId, string Message)> Tcs)> _waiters = [];

        public IReadOnlyList<(LogLevel Level, EventId EventId, string Message)> Records => _records.ToArray();

        public Task<(LogLevel Level, EventId EventId, string Message)> WaitForRecordAsync(
            Func<(LogLevel Level, EventId EventId, string Message), bool> predicate,
            TimeSpan timeout)
        {
            TaskCompletionSource<(LogLevel Level, EventId EventId, string Message)> tcs;
            lock (_gate)
            {
                foreach (var existing in _records)
                {
                    if (predicate(existing))
                    {
                        return Task.FromResult(existing);
                    }
                }

                tcs = new TaskCompletionSource<(LogLevel Level, EventId EventId, string Message)>(TaskCreationOptions.RunContinuationsAsynchronously);
                _waiters.Add((predicate, tcs));
            }

            return tcs.Task.WaitAsync(timeout);
        }

        public ILogger CreateLogger(string categoryName) => new Logger(this);

        public void Dispose()
        {
        }

        private sealed class Logger(AsyncCapturingLoggerProvider owner) : ILogger
        {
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
                owner._records.Enqueue(entry);
                lock (owner._gate)
                {
                    for (var i = owner._waiters.Count - 1; i >= 0; i--)
                    {
                        if (owner._waiters[i].Predicate(entry))
                        {
                            owner._waiters[i].Tcs.TrySetResult(entry);
                            owner._waiters.RemoveAt(i);
                        }
                    }
                }
            }
        }
    }

    [Fact]
    public async Task GetResponse_Roundtrip()
    {
        string? observedCorrelation = null;
        string? observedCausation = null;
        string? observedRequestId = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                observedCorrelation = ctx.Envelope.CorrelationId;
                observedRequestId = ctx.Envelope.MessageId;
                Assert.DoesNotContain(AsterHeaders.ReplyTo, ctx.Envelope.Headers.Keys);
                await ctx.Respond(new PongResponse(ctx.Message.Key, "pong"), ctx.CancellationToken);
                observedCausation = ctx.Envelope.MessageId;
            }));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var resp = await client.GetResponse(
                new PingRequest("k-1"),
                new RequestOptions { CorrelationId = "corr-123" });

            Assert.Equal("k-1", resp.Key);
            Assert.Equal("pong", resp.Note);
            Assert.Equal("corr-123", observedCorrelation);
            Assert.NotNull(observedRequestId);
            Assert.Equal(observedRequestId, observedCausation);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Timeout_RequestTimeoutException_PendingRemoved()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        var delivered = TestAsync.NewTcs();
        var releaseResponder = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => t.TimeProvider = fakeTime);
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o =>
                {
                    o.Destination = "ping-svc";
                    o.DefaultTimeout = TimeSpan.FromSeconds(5);
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(fakeTime);
                s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
                {
                    delivered.TrySetResult();
                    await releaseResponder.Task.WaitAsync(TestAsync.SafetyTimeout);
                    await ctx.Respond(new PongResponse(ctx.Message.Key), ctx.CancellationToken);
                });
            });

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var pendingTask = client.GetResponse(new PingRequest("slow"));
            await delivered.Task.WaitAsync(TestAsync.SafetyTimeout);

            fakeTime.Advance(TimeSpan.FromSeconds(4));
            Assert.False(pendingTask.IsCompleted);

            fakeTime.Advance(TimeSpan.FromSeconds(1));
            var timeoutEx = await Assert.ThrowsAsync<RequestTimeoutException>(() => pendingTask);
            Assert.Contains("ping-svc", timeoutEx.Message, StringComparison.Ordinal);
        }
        finally
        {
            releaseResponder.TrySetResult();
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Cancelled_OCE_PendingRemoved()
    {
        var delivered = TestAsync.NewTcs();
        var releaseResponder = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                delivered.TrySetResult();
                await releaseResponder.Task.WaitAsync(TestAsync.SafetyTimeout);
                await ctx.Respond(new PongResponse(ctx.Message.Key), CancellationToken.None);
            }));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            using var cts = new CancellationTokenSource();
            var task = client.GetResponse(new PingRequest("cancel-me"), cancellationToken: cts.Token);
            await delivered.Task.WaitAsync(TestAsync.SafetyTimeout);

            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
        }
        finally
        {
            releaseResponder.TrySetResult();
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task LateResponse_DiscardedCounted_Acked()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        var logs = new AsyncCapturingLoggerProvider();
        var requestConsumed = TestAsync.NewTcs();
        var sendLateReply = TestAsync.NewTcs();
        var replySent = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => t.TimeProvider = fakeTime);
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o =>
                {
                    o.Destination = "ping-svc";
                    o.DefaultTimeout = TimeSpan.FromSeconds(2);
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(fakeTime);
                s.AddLogging(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(logs));
                s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
                {
                    requestConsumed.TrySetResult();
                    await sendLateReply.Task.WaitAsync(TestAsync.SafetyTimeout);
                    await ctx.Respond(new PongResponse(ctx.Message.Key), ctx.CancellationToken);
                    replySent.TrySetResult();
                });
            });

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var pendingTask = client.GetResponse(new PingRequest("late"));
            await requestConsumed.Task.WaitAsync(TestAsync.SafetyTimeout);

            fakeTime.Advance(TimeSpan.FromSeconds(2));
            await Assert.ThrowsAsync<RequestTimeoutException>(() => pendingTask);

            sendLateReply.TrySetResult();
            await replySent.Task.WaitAsync(TestAsync.SafetyTimeout);

            var lateLog = await logs.WaitForRecordAsync(r => r.EventId.Id == 2701, TestAsync.SafetyTimeout);
            Assert.Equal(LogLevel.Debug, lateLog.Level);
            var lateMetric = Assert.Single(capture.Instrument("aster.messaging.request.late_responses"));
            Assert.Equal("aster.reply", TelemetryCapture.Tag(lateMetric, "aster.endpoint.name"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task UnroutableDestination_UnroutableMessageException()
    {
        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "missing-endpoint");
        });

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            await Assert.ThrowsAsync<UnroutableMessageException>(() => client.GetResponse(new PingRequest("k-1")));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_WithoutReplyTo_Throws()
    {
        Exception? observed = null;
        var done = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                try
                {
                    await ctx.Respond(new PongResponse(ctx.Message.Key), ctx.CancellationToken);
                }
                catch (Exception ex)
                {
                    observed = ex;
                }
                finally
                {
                    done.TrySetResult();
                }
            }));

        await host.StartAsync();
        try
        {
            await host.Services.GetRequiredService<IPublishEndpoint>().Publish(new PingRequest("no-reply-to"));
            await done.Task.WaitAsync(TestAsync.SafetyTimeout);
            Assert.IsType<InvalidOperationException>(observed);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData("payments")]
    [InlineData("ASTER.REPLY.0123456789abcdef0123456789abcdef")]
    [InlineData("aster.reply.nothex0123456789abcdef0123456789ab")]
    [InlineData("aster.reply.0123456789abcdef")]
    [InlineData("aster.reply.0123456789abcdef0123456789abcdef00")]
    public async Task Respond_ForeignReplyTo_Throws_NothingSent(string forgedReplyTo)
    {
        var logs = new AsyncCapturingLoggerProvider();
        var paymentsReceived = new ConcurrentQueue<MessageEnvelope>();
        var sentinelDone = TestAsync.NewTcs();
        Exception? observed = null;
        var consumerDone = TestAsync.NewTcs();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => transport = t);
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddConsumer<RecordingPaymentsConsumer>();
                m.ConfigureEndpoint<RecordingPaymentsConsumer>(e =>
                {
                    e.Name = "payments";
                    e.ConcurrentMessageLimit = 1;
                });
                m.AddMessageContract<PongResponse>();
            },
            s =>
            {
                s.AddSingleton<ILoggerProvider>(logs);
                s.AddSingleton(paymentsReceived);
                s.AddSingleton(sentinelDone);
                s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
                {
                    try
                    {
                        await ctx.Respond(new PongResponse(ctx.Message.Key), ctx.CancellationToken);
                    }
                    catch (Exception ex)
                    {
                        observed = ex;
                    }
                    finally
                    {
                        consumerDone.TrySetResult();
                    }
                });
            });

        await host.StartAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var envelope = factory.Create(new PingRequest("forged"));
            var forgedHeaders = new Dictionary<string, string>(envelope.Headers, StringComparer.Ordinal)
            {
                [AsterHeaders.ReplyTo] = forgedReplyTo,
            };
            await transport!.Publisher.Send(envelope with { Headers = forgedHeaders }, "ping-svc");
            await consumerDone.Task.WaitAsync(TestAsync.SafetyTimeout);

            var sendEndpoint = await host.Services.GetRequiredService<ISendEndpointProvider>()
                .GetSendEndpoint(new EndpointAddress("payments"));
            await sendEndpoint.Send(new SentinelPing("s-1"));
            await sentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);

            Assert.IsType<InvalidOperationException>(observed);
            Assert.Empty(paymentsReceived);

            var warn = await logs.WaitForRecordAsync(r => r.EventId.Id == 2704, TestAsync.SafetyTimeout);
            Assert.Equal(LogLevel.Warning, warn.Level);
            Assert.DoesNotContain(forgedReplyTo, warn.Message, StringComparison.Ordinal);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_Twice_Throws()
    {
        Exception? secondEx = null;
        var done = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                await ctx.Respond(new PongResponse("first"), ctx.CancellationToken);
                try
                {
                    await ctx.Respond(new PongResponse("second"), ctx.CancellationToken);
                }
                catch (Exception ex)
                {
                    secondEx = ex;
                }
                finally
                {
                    done.TrySetResult();
                }
            }));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var resp = await client.GetResponse(new PingRequest("one"));
            await done.Task.WaitAsync(TestAsync.SafetyTimeout);

            Assert.Equal("first", resp.Key);
            Assert.IsType<InvalidOperationException>(secondEx);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ResponseContractMismatch_Faults()
    {
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => transport = t);
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
                m.AddRequestClient<AltResponse, AltResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                await ctx.Respond(new AltResponse(ctx.Message.Key), ctx.CancellationToken);
            }));

        await host.StartAsync();
        try
        {
            _ = transport;
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var ex = await Assert.ThrowsAsync<MessagingException>(() => client.GetResponse(new PingRequest("mismatch")));
            Assert.Contains("Unexpected response contract", ex.Message, StringComparison.Ordinal);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task PendingLimit_Exceeded_Throws()
    {
        var sentCount = 0;
        var all10kPending = TestAsync.NewTcs();
        var transport = new ReplyBehaviorTransport
        {
            MutableCapabilities = new TransportCapabilities
            {
                PublisherConfirms = true,
                NativeDeadLettering = true,
                ConcurrentConsumers = true,
                TemporaryEndpoints = true,
                MessagingSystem = "aster_test",
            },
            OnSend = (env, dest, _) =>
            {
                if (dest == "ping-svc" && Interlocked.Increment(ref sentCount) == 10_000)
                {
                    all10kPending.TrySetResult();
                }

                return Task.FromResult(new TransportPublishResult(true, true));
            },
        };

        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<ReplyBehaviorTransport>("test", t =>
            {
                t.MutableCapabilities = transport.MutableCapabilities;
                t.OnSend = transport.OnSend;
            });
            m.AddRequestClient<PingRequest, PongResponse>(o =>
            {
                o.Destination = "ping-svc";
                o.DefaultTimeout = TimeSpan.FromMinutes(5);
            });
        });

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            using var cts = new CancellationTokenSource();
            var pendingTasks = new Task<PongResponse>[10_000];
            for (var i = 0; i < pendingTasks.Length; i++)
            {
                pendingTasks[i] = client.GetResponse(new PingRequest("k-" + i), cancellationToken: cts.Token);
            }

            await all10kPending.Task.WaitAsync(TestAsync.SafetyTimeout);

            var limitEx = await Assert.ThrowsAsync<MessagingException>(() => client.GetResponse(new PingRequest("overflow")));
            Assert.Contains("Too many pending requests", limitEx.Message, StringComparison.Ordinal);

            cts.Cancel();
            foreach (var task in pendingTasks)
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
            }

            // Once pending entries are cleaned up, new requests are accepted again.
            var afterCancel = Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => client.GetResponse(new PingRequest("recovered"), cancellationToken: new CancellationToken(canceled: true)));
            await afterCancel;
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ReplyEndpoint_NotInTopology()
    {
        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddConsumer<EchoPingConsumer>();
            m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
        });

        await host.StartAsync();
        try
        {
            var topology = host.Services.GetRequiredService<IMessagingTopology>();
            var endpoint = Assert.Single(topology.Endpoints);
            Assert.Equal("ping-svc", endpoint.Name);
            Assert.DoesNotContain(topology.Endpoints, e => e.Temporary || e.Name.StartsWith("aster.reply.", StringComparison.Ordinal));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Concurrent1000Requests_AllCorrelatedCorrectly()
    {
        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddConsumer<EchoPingConsumer>();
            m.ConfigureEndpoint<EchoPingConsumer>(e =>
            {
                e.Name = "ping-svc";
                e.ConcurrentMessageLimit = 8;
            });
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
        });

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var tasks = Enumerable.Range(0, 1_000)
                .Select(async i =>
                {
                    var key = "req-" + i;
                    var resp = await client.GetResponse(new PingRequest(key));
                    Assert.Equal(key, resp.Key);
                })
                .ToArray();

            await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_ThenCommitFails_NoResponseSent()
    {
        var shouldThrow = true;
        var deadLettered = TestAsync.NewTcs();
        var sentToReply = new ConcurrentQueue<(string Destination, MessageEnvelope Envelope)>();
        var transport = new ReplyBehaviorTransport
        {
            MutableCapabilities = new TransportCapabilities
            {
                PublisherConfirms = true,
                NativeDeadLettering = true,
                ConcurrentConsumers = true,
                TemporaryEndpoints = true,
                MessagingSystem = "aster_test",
            },
            OnSend = (env, dest, _) =>
            {
                if (dest.StartsWith("aster.reply.", StringComparison.Ordinal))
                {
                    sentToReply.Enqueue((dest, env));
                }

                return Task.FromResult(new TransportPublishResult(true, true));
            },
        };

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("test", t =>
                {
                    t.MutableCapabilities = transport.MutableCapabilities;
                    t.OnSend = transport.OnSend;
                    transport = t;
                });
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.UseConsumeMiddleware<PostNextThrowMiddleware>(ConsumeMiddlewarePosition.Innermost);
            },
            s =>
            {
                s.AddSingleton<Func<bool>>(() => shouldThrow);
                s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(ctx =>
                    ctx.Respond(new PongResponse("never-sent"), ctx.CancellationToken));
            });

        await host.StartAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var env = factory.Create(new PingRequest("req-1"));
            var msg = new TransportMessage(env, "test", "ping-svc", deliveryCount: 1)
            {
                ReplyTo = "aster.reply." + Guid.NewGuid().ToString("N"),
            };

            var outcome = await transport.Deliver(msg);
            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
            var commitEx = Assert.IsType<InvalidOperationException>(outcome.Exception);
            Assert.Equal("Simulated commit failure after handler.", commitEx.Message);
            Assert.Empty(sentToReply);
            deadLettered.TrySetResult();
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_AttemptFailsThenRetrySucceeds_ExactlyOneResponseSent()
    {
        var attempt = 0;
        var replyPayloads = new ConcurrentQueue<PongResponse>();
        var transport = new ReplyBehaviorTransport
        {
            MutableCapabilities = new TransportCapabilities
            {
                PublisherConfirms = true,
                NativeDeadLettering = true,
                ConcurrentConsumers = true,
                TemporaryEndpoints = true,
                MessagingSystem = "aster_test",
            },
        };

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("test", t =>
                {
                    t.MutableCapabilities = transport.MutableCapabilities;
                    transport = t;
                });
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e =>
                {
                    e.Name = "ping-svc";
                    e.Retry = new RetryPolicyOptions
                    {
                        MaxAttempts = 2,
                        InitialDelay = TimeSpan.Zero,
                        MaxDelay = TimeSpan.Zero,
                        JitterFactor = 0,
                    };
                });
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                var current = Interlocked.Increment(ref attempt);
                await ctx.Respond(new PongResponse($"attempt-{current}"), ctx.CancellationToken);
                if (current == 1)
                {
                    throw new TimeoutException("transient attempt 1");
                }
            }));

        await host.StartAsync();
        try
        {
            var serializer = host.Services.GetRequiredService<IMessageSerializer>();
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var replyEndpoint = "aster.reply." + Guid.NewGuid().ToString("N");

            transport.OnSend = (env, dest, _) =>
            {
                if (dest == replyEndpoint)
                {
                    replyPayloads.Enqueue((PongResponse)serializer.Deserialize(env.Body, typeof(PongResponse)));
                }

                return Task.FromResult(new TransportPublishResult(true, true));
            };

            var msg = new TransportMessage(factory.Create(new PingRequest("retry-me")), "test", "ping-svc", deliveryCount: 1)
            {
                ReplyTo = replyEndpoint,
            };

            var outcome = await transport.Deliver(msg);
            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
            Assert.Equal(2, attempt);
            var sent = Assert.Single(replyPayloads);
            Assert.Equal("attempt-2", sent.Key);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_ReplyQueueGone_RequestAcked_FailureCounted()
    {
        var logs = new AsyncCapturingLoggerProvider();
        ReplyBehaviorTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("test", t =>
                {
                    t.MutableCapabilities = new TransportCapabilities
                    {
                        PublisherConfirms = true,
                        NativeDeadLettering = true,
                        ConcurrentConsumers = true,
                        TemporaryEndpoints = true,
                        MessagingSystem = "aster_test",
                    };
                    t.OnSend = (_, dest, _) => dest.StartsWith("aster.reply.", StringComparison.Ordinal)
                        ? Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: false, Reason: "reply-queue-gone"))
                        : Task.FromResult(new TransportPublishResult(true, true));
                    transport = t;
                });
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddMessageContract<PongResponse>();
            },
            s => s.AddSingleton<ILoggerProvider>(logs));

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);

        await host.StartAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var msg = new TransportMessage(factory.Create(new PingRequest("gone")), "test", "ping-svc", deliveryCount: 1)
            {
                ReplyTo = "aster.reply." + Guid.NewGuid().ToString("N"),
            };

            var outcome = await transport!.Deliver(msg);
            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);

            var warn = await logs.WaitForRecordAsync(r => r.EventId.Id == 2703, TestAsync.SafetyTimeout);
            Assert.Equal(LogLevel.Warning, warn.Level);
            Assert.Single(capture.Instrument("aster.messaging.request.reply_failures"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_SendFails_WarningLogged_NotDeadLettered()
    {
        var logs = new AsyncCapturingLoggerProvider();
        var observer = new RecordingDeadLetterObserver();
        ReplyBehaviorTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("test", t =>
                {
                    t.MutableCapabilities = new TransportCapabilities
                    {
                        PublisherConfirms = true,
                        NativeDeadLettering = true,
                        ConcurrentConsumers = true,
                        TemporaryEndpoints = true,
                        MessagingSystem = "aster_test",
                    };
                    t.OnSend = (_, dest, _) => dest.StartsWith("aster.reply.", StringComparison.Ordinal)
                        ? throw new TransportUnavailableException("broker disconnected")
                        : Task.FromResult(new TransportPublishResult(true, true));
                    transport = t;
                });
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddDeadLetterObserver<RecordingDeadLetterObserver>();
                m.AddMessageContract<PongResponse>();
            },
            s =>
            {
                s.AddSingleton<ILoggerProvider>(logs);
                s.AddSingleton(observer);
            });

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);

        await host.StartAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var msg = new TransportMessage(factory.Create(new PingRequest("send-fail")), "test", "ping-svc", deliveryCount: 1)
            {
                ReplyTo = "aster.reply." + Guid.NewGuid().ToString("N"),
            };

            var outcome = await transport!.Deliver(msg);
            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
            Assert.Empty(observer.Contexts);

            var warn = await logs.WaitForRecordAsync(r => r.EventId.Id == 2703, TestAsync.SafetyTimeout);
            Assert.Equal(LogLevel.Warning, warn.Level);
            Assert.Single(capture.Instrument("aster.messaging.request.reply_failures"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_ValidationError_ThrownToConsumer()
    {
        Exception? respondError = null;
        var done = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.MaxMessageBodyBytes = 128;
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
                m.AddMessageContract<HugeResponse>();
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                try
                {
                    await ctx.Respond(new HugeResponse(new string('A', 512)), ctx.CancellationToken);
                }
                catch (Exception ex)
                {
                    respondError = ex;
                }
                finally
                {
                    done.TrySetResult();
                    await ctx.Respond(new PongResponse("fallback"), ctx.CancellationToken);
                }
            }));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var resp = await client.GetResponse(new PingRequest("ok"));
            await done.Task.WaitAsync(TestAsync.SafetyTimeout);

            Assert.IsType<ArgumentException>(respondError);
            Assert.Equal("fallback", resp.Key);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Timeout_vs_Response_Race(bool responseFirst)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        var logs = new AsyncCapturingLoggerProvider();
        var enteredBeforeComplete = TestAsync.NewTcs<string>();
        var releaseBeforeComplete = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => t.TimeProvider = fakeTime);
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o =>
                {
                    o.Destination = "ping-svc";
                    o.DefaultTimeout = TimeSpan.FromSeconds(5);
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(fakeTime);
                s.AddLogging(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(logs));
            });

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);
        var lateCounterObserved = TestAsync.NewTcs();
        using var lateListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, runtime.Telemetry.Meter)
                    && string.Equals(instrument.Name, "aster.messaging.request.late_responses", StringComparison.Ordinal))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        lateListener.SetMeasurementEventCallback<long>((_, _, _, _) => lateCounterObserved.TrySetResult());
        lateListener.Start();

        runtime.TestHooks = new MessagingRuntimeTestHooks
        {
            BeforeCompletePending = async requestId =>
            {
                enteredBeforeComplete.TrySetResult(requestId);
                await releaseBeforeComplete.Task.WaitAsync(TestAsync.SafetyTimeout);
            },
        };

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var responseTask = client.GetResponse(new PingRequest("race"));

            await enteredBeforeComplete.Task.WaitAsync(TestAsync.SafetyTimeout);

            if (responseFirst)
            {
                releaseBeforeComplete.TrySetResult();
                var response = await responseTask.WaitAsync(TestAsync.SafetyTimeout);
                Assert.Equal("race", response.Key);
            }
            else
            {
                fakeTime.Advance(TimeSpan.FromSeconds(5));
                await Assert.ThrowsAsync<RequestTimeoutException>(() => responseTask.WaitAsync(TestAsync.SafetyTimeout));

                releaseBeforeComplete.TrySetResult();
                await logs.WaitForRecordAsync(r => r.EventId.Id == 2701, TestAsync.SafetyTimeout);
                await lateCounterObserved.Task.WaitAsync(TestAsync.SafetyTimeout);
                Assert.Single(capture.Instrument("aster.messaging.request.late_responses"));
            }
        }
        finally
        {
            releaseBeforeComplete.TrySetResult();
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Metrics_TagValues_RequestReply_UsesAsterReply()
    {
        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddConsumer<EchoPingConsumer>();
            m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
        });

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var resp = await client.GetResponse(new PingRequest(Sentinel, Sentinel));
            Assert.Equal(Sentinel, resp.Key);

            var allowedValues = new HashSet<string>(StringComparer.Ordinal)
            {
                "mem", "ping-svc", "aster_inmemory",
                "rr.ping/v1", "rr.pong/v1",
                "_unknown", "_other", "_OTHER", "aster.reply",
                "publish", "send", "process", "request",
                "success", "redelivered", "dead_lettered", "abandoned", "not_confirmed",
            };

            var sentMeasurements = capture.Instrument("messaging.client.sent.messages");
            Assert.Equal(2, sentMeasurements.Count);
            Assert.Contains(sentMeasurements, m => Equals(TelemetryCapture.Tag(m, "messaging.destination.name"), "ping-svc"));
            Assert.Contains(sentMeasurements, m => Equals(TelemetryCapture.Tag(m, "messaging.destination.name"), "aster.reply"));

            foreach (var measurement in capture.Measurements)
            {
                foreach (var tag in measurement.Tags)
                {
                    Assert.Contains(tag.Key, TelemetryCapture.MetricTagAllowList);
                    Assert.True(
                        tag.Value is string s && allowedValues.Contains(s),
                        $"Unexpected tag value '{tag.Value}' on {measurement.Instrument}.{tag.Key}.");
                }
            }

            var requestSpan = Assert.Single(capture.ByKind(ActivityKind.Client));
            Assert.Equal("request ping-svc", requestSpan.DisplayName);
            Assert.DoesNotContain(capture.Activities, a =>
                a.DisplayName.Contains(Sentinel, StringComparison.Ordinal)
                || a.TagObjects.Any(t => t.Value?.ToString()?.Contains(Sentinel, StringComparison.Ordinal) == true));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(999)]
    [InlineData(300_001)]
    public async Task RequestOptions_TimeoutOutOfRange_Throws(int timeoutMs)
    {
        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
        });

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                client.GetResponse(new PingRequest("bad"), new RequestOptions { Timeout = TimeSpan.FromMilliseconds(timeoutMs) }));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task RequestClient_TransportWithoutTemporaryEndpoints_FailsAtStart()
    {
        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<FakeTransport>("no-temp", t =>
                t.MutableCapabilities = new TransportCapabilities
                {
                    PublisherConfirms = true,
                    TemporaryEndpoints = false,
                });
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
        });

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => host.StartAsync());
    }

    [Fact]
    public async Task Respond_ControlCharInReplyTo_Throws_And_MalformedReplyPayload_Rejected2702()
    {
        var logs = new AsyncCapturingLoggerProvider();
        Exception? replyToError = null;
        var sentRequest = TestAsync.NewTcs<(string MessageId, string ReplyTo)>();
        ReplyBehaviorTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("test", t =>
                {
                    t.OnSend = (env, dest, _) =>
                    {
                        if (dest == "ping-svc" && env.Headers is not null && env.Headers.TryGetValue(AsterHeaders.ReplyTo, out var replyTo))
                        {
                            sentRequest.TrySetResult((env.MessageId, replyTo));
                        }

                        return Task.FromResult(new TransportPublishResult(true, true));
                    };
                    transport = t;
                });
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s =>
            {
                s.AddLogging(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(logs));
                s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
                {
                    try
                    {
                        await ctx.Respond(new PongResponse(ctx.Message.Key), ctx.CancellationToken);
                    }
                    catch (Exception ex)
                    {
                        replyToError = ex;
                    }
                });
            });

        await host.StartAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var env = factory.Create(new PingRequest("bad-nl"));
            var outcome = await transport!.Deliver(new TransportMessage(env, "test", "ping-svc", 1)
            {
                ReplyTo = "aster.reply.0123456789abcdef0123456789abcdef\n",
            });
            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
            Assert.IsType<InvalidOperationException>(replyToError);

            // Also verify malformed reply payload for an active pending request logs Warning 2702 and rejects.
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var pendingTask = client.GetResponse(new PingRequest("wait"), new RequestOptions { Timeout = TimeSpan.FromSeconds(10) });
            var (pendingId, replyEndpointName) = await sentRequest.Task.WaitAsync(TestAsync.SafetyTimeout);

            var corruptReply = factory.Create(new PongResponse("x")) with
            {
                Body = Encoding.UTF8.GetBytes("{not-valid-json"),
            };
            var replyOutcome = await transport.Deliver(new TransportMessage(corruptReply, "test", replyEndpointName, 1)
            {
                InReplyTo = pendingId,
            });
            Assert.Equal(DeliveryDisposition.DeadLettered, replyOutcome.Disposition);
            Assert.Equal("rejected", replyOutcome.Reason);
            var warn = await logs.WaitForRecordAsync(r => r.EventId.Id == 2702, TestAsync.SafetyTimeout);
            Assert.Equal(LogLevel.Warning, warn.Level);

            var validReply = factory.Create(new PongResponse("recovered-reply"));
            var okOutcome = await transport.Deliver(new TransportMessage(validReply, "test", replyEndpointName, 1)
            {
                InReplyTo = pendingId,
            });
            Assert.Equal(DeliveryDisposition.Acked, okOutcome.Disposition);
            Assert.Equal("recovered-reply", (await pendingTask.WaitAsync(TestAsync.SafetyTimeout)).Key);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public void RequestClient_ConfigurationValidation_AggregatesErrors()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() => services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddRequestClient<PingRequest, PongResponse>(o =>
            {
                o.Destination = "INVALID DEST!";
                o.Transport = "unknown";
                o.DefaultTimeout = TimeSpan.FromMilliseconds(500);
            });
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            m.AddRequestClient<UnattributedMessage, PongResponse>(o => o.Destination = "ping-svc");
        }));

        Assert.True(ex.Errors.Count >= 4, string.Join(Environment.NewLine, ex.Errors));
    }

    [Fact]
    public async Task GetResponse_BlockedSend_TimesOutViaFakeTimeProvider_BeforeSendCompletes()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        var sendEntered = TestAsync.NewTcs();
        var releaseSend = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("test", t =>
                {
                    t.OnSend = async (_, _, ct) =>
                    {
                        sendEntered.TrySetResult();
                        await releaseSend.Task.WaitAsync(ct);
                        return new TransportPublishResult(true, true);
                    };
                });
                m.AddRequestClient<PingRequest, PongResponse>(o =>
                {
                    o.Destination = "ping-svc";
                    o.DefaultTimeout = TimeSpan.FromSeconds(3);
                });
            },
            s => s.AddSingleton<TimeProvider>(fakeTime));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var responseTask = client.GetResponse(new PingRequest("blocked-send"));
            await sendEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

            fakeTime.Advance(TimeSpan.FromSeconds(2));
            Assert.False(responseTask.IsCompleted);

            fakeTime.Advance(TimeSpan.FromSeconds(1));
            var timeoutEx = await Assert.ThrowsAsync<RequestTimeoutException>(() => responseTask.WaitAsync(TestAsync.SafetyTimeout));
            Assert.Contains("ping-svc", timeoutEx.Message, StringComparison.Ordinal);
        }
        finally
        {
            releaseSend.TrySetResult();
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Respond_TransportWithoutTemporaryEndpoints_ThrowsInvalidOperation_NothingSent()
    {
        ReplyBehaviorTransport? transport = null;
        var sendCalls = 0;
        Exception? respondError = null;
        var done = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("no-temp-reply", t =>
                {
                    t.MutableCapabilities = new TransportCapabilities
                    {
                        PublisherConfirms = true,
                        NativeDeadLettering = true,
                        ConcurrentConsumers = true,
                        TemporaryEndpoints = false,
                        MessagingSystem = "aster_test",
                    };
                    t.OnSend = (_, _, _) =>
                    {
                        Interlocked.Increment(ref sendCalls);
                        return Task.FromResult(new TransportPublishResult(true, true));
                    };
                    transport = t;
                });
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddMessageContract<PongResponse>();
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                try
                {
                    await ctx.Respond(new PongResponse(ctx.Message.Key), ctx.CancellationToken);
                }
                catch (Exception ex)
                {
                    respondError = ex;
                }
                finally
                {
                    done.TrySetResult();
                }
            }));

        await host.StartAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var msg = new TransportMessage(factory.Create(new PingRequest("k-1")), "no-temp-reply", "ping-svc", 1)
            {
                ReplyTo = "aster.reply." + Guid.NewGuid().ToString("N"),
            };

            var outcome = await transport!.Deliver(msg);
            await done.Task.WaitAsync(TestAsync.SafetyTimeout);

            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
            Assert.IsType<InvalidOperationException>(respondError);
            Assert.Equal(0, Volatile.Read(ref sendCalls));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task GetResponse_UserSuppliedMessageId_IgnoredForCorrelation_LateFirstReplyDoesNotCompleteSecondRequest()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        var logs = new AsyncCapturingLoggerProvider();
        var req1Entered = TestAsync.NewTcs<string>();
        var releaseReq1 = TestAsync.NewTcs();
        var req2Entered = TestAsync.NewTcs<string>();
        var releaseReq2 = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => t.TimeProvider = fakeTime);
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e =>
                {
                    e.Name = "ping-svc";
                    e.ConcurrentMessageLimit = 4;
                });
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(fakeTime);
                s.AddLogging(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(logs));
                s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
                {
                    if (ctx.Message.Key == "first")
                    {
                        req1Entered.TrySetResult(ctx.Envelope.MessageId);
                        await releaseReq1.Task.WaitAsync(TestAsync.SafetyTimeout);
                        await ctx.Respond(new PongResponse("first-late"), ctx.CancellationToken);
                    }
                    else
                    {
                        req2Entered.TrySetResult(ctx.Envelope.MessageId);
                        await releaseReq2.Task.WaitAsync(TestAsync.SafetyTimeout);
                        await ctx.Respond(new PongResponse("second-ok"), ctx.CancellationToken);
                    }
                });
            });

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);
        var lateCounterObserved = TestAsync.NewTcs();
        using var lateListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, runtime.Telemetry.Meter)
                    && string.Equals(instrument.Name, "aster.messaging.request.late_responses", StringComparison.Ordinal))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        lateListener.SetMeasurementEventCallback<long>((_, _, _, _) => lateCounterObserved.TrySetResult());
        lateListener.Start();

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            const string sharedUserMessageId = "user-fixed-correlation-id";

            var req1Task = client.GetResponse(
                new PingRequest("first"),
                new RequestOptions { MessageId = sharedUserMessageId, Timeout = TimeSpan.FromSeconds(2) });
            var req1Id = await req1Entered.Task.WaitAsync(TestAsync.SafetyTimeout);
            Assert.NotEqual(sharedUserMessageId, req1Id);
            Assert.Equal(32, req1Id.Length);

            fakeTime.Advance(TimeSpan.FromSeconds(2));
            await Assert.ThrowsAsync<RequestTimeoutException>(() => req1Task.WaitAsync(TestAsync.SafetyTimeout));

            var req2Task = client.GetResponse(
                new PingRequest("second"),
                new RequestOptions { MessageId = sharedUserMessageId, Timeout = TimeSpan.FromSeconds(5) });
            var req2Id = await req2Entered.Task.WaitAsync(TestAsync.SafetyTimeout);
            Assert.NotEqual(sharedUserMessageId, req2Id);
            Assert.NotEqual(req1Id, req2Id);

            // Release the late reply for request 1; it must be discarded as late and NEVER complete request 2.
            releaseReq1.TrySetResult();
            await logs.WaitForRecordAsync(r => r.EventId.Id == 2701, TestAsync.SafetyTimeout);
            await lateCounterObserved.Task.WaitAsync(TestAsync.SafetyTimeout);

            Assert.Single(capture.Instrument("aster.messaging.request.late_responses"));
            Assert.False(req2Task.IsCompleted);

            releaseReq2.TrySetResult();
            var req2Response = await req2Task.WaitAsync(TestAsync.SafetyTimeout);
            Assert.Equal("second-ok", req2Response.Key);
        }
        finally
        {
            releaseReq1.TrySetResult();
            releaseReq2.TrySetResult();
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task PendingFaultedBeforeAwait_SendFails_NoUnobservedTaskException()
    {
        var unobserved = new ConcurrentQueue<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            foreach (var inner in e.Exception.Flatten().InnerExceptions)
            {
                if (inner is TransportUnavailableException
                    && inner.Message.Contains("unobserved-fault-test", StringComparison.OrdinalIgnoreCase))
                {
                    unobserved.Enqueue(inner);
                    e.SetObserved();
                }
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await ExecuteFaultedPendingWithFailedSendAsync();

            for (var i = 0; i < 3; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
            }

            Assert.Empty(unobserved);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task ExecuteFaultedPendingWithFailedSendAsync()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        var sendEntered = TestAsync.NewTcs();
        var releaseSend = TestAsync.NewTcs();
        var health = new TransportHealth(TransportHealthStatus.Healthy, "healthy");

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("unobserved-fault-test", t =>
                {
                    t.HealthBehavior = () => health;
                    t.OnSend = async (_, _, ct) =>
                    {
                        sendEntered.TrySetResult();
                        await releaseSend.Task.WaitAsync(TestAsync.SafetyTimeout, ct);
                        return new TransportPublishResult(Confirmed: true, Routed: false, Reason: "unroutable-after-fault");
                    };
                });
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddSingleton<TimeProvider>(fakeTime));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            var getResponseTask = client.GetResponse(new PingRequest("fault-during-send"));
            await sendEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

            // Fault the transport and trigger the 100 ms fault-watch timer while Send is still in progress.
            health = new TransportHealth(TransportHealthStatus.Unhealthy, "transport-faulted");
            fakeTime.Advance(TimeSpan.FromMilliseconds(100));

            // Release Send to return Routed=false so caller throws UnroutableMessageException without ever awaiting pending.Task.
            releaseSend.TrySetResult();
            await Assert.ThrowsAsync<UnroutableMessageException>(() => getResponseTask.WaitAsync(TestAsync.SafetyTimeout));
        }
        finally
        {
            releaseSend.TrySetResult();
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task StopOrDisposeDuringSend_ThrowsOceOrTransportUnavailable_NotObjectDisposed(
        bool useDisposeDirectly,
        bool sendThrowsObjectDisposed)
    {
        var sendEntered = TestAsync.NewTcs();
        var releaseSend = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<ReplyBehaviorTransport>("test", t =>
            {
                t.OnSend = async (_, _, ct) =>
                {
                    sendEntered.TrySetResult();
                    if (sendThrowsObjectDisposed)
                    {
                        await releaseSend.Task.WaitAsync(TestAsync.SafetyTimeout, CancellationToken.None);
                        throw new ObjectDisposedException("SimulatedDisposedTransport");
                    }

                    await releaseSend.Task.WaitAsync(ct);
                    return new TransportPublishResult(true, true);
                };
            });
            m.AddRequestClient<PingRequest, PongResponse>(o =>
            {
                o.Destination = "ping-svc";
                o.DefaultTimeout = TimeSpan.FromSeconds(30);
            });
        });

        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();

        var requestTask = client.GetResponse(new PingRequest("stop-during-send"));
        await sendEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        Task lifecycleTask = useDisposeDirectly
            ? runtime.DisposeAsync().AsTask()
            : host.StopAsync();

        if (sendThrowsObjectDisposed)
        {
            releaseSend.TrySetResult();
        }

        var ex = await Assert.ThrowsAnyAsync<Exception>(() => requestTask.WaitAsync(TestAsync.SafetyTimeout));
        Assert.False(ex is ObjectDisposedException, $"Unexpected ObjectDisposedException: {ex}");
        Assert.True(
            ex is OperationCanceledException or TransportUnavailableException,
            $"Expected OperationCanceledException or TransportUnavailableException, got {ex.GetType().FullName}: {ex}");

        await lifecycleTask.WaitAsync(TestAsync.SafetyTimeout);
        if (!useDisposeDirectly)
        {
            await runtime.DisposeAsync();
        }
    }

    [Fact]
    public async Task ReplyConsumer_Logs_SanitizeControlCharsInMessageIdAndInReplyTo()
    {
        var logs = new AsyncCapturingLoggerProvider();
        var sentRequest = TestAsync.NewTcs<(string MessageId, string ReplyTo)>();
        ReplyBehaviorTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<ReplyBehaviorTransport>("test", t =>
                {
                    t.OnSend = (env, dest, _) =>
                    {
                        if (dest == "ping-svc" && env.Headers is not null && env.Headers.TryGetValue(AsterHeaders.ReplyTo, out var replyTo))
                        {
                            sentRequest.TrySetResult((env.MessageId, replyTo));
                        }

                        return Task.FromResult(new TransportPublishResult(true, true));
                    };
                    transport = t;
                });
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddLogging(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(logs)));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            using var cts = new CancellationTokenSource();
            var reqTask = client.GetResponse(new PingRequest("probe"), cancellationToken: cts.Token);
            var (_, replyEndpointName) = await sentRequest.Task.WaitAsync(TestAsync.SafetyTimeout);
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reqTask.WaitAsync(TestAsync.SafetyTimeout));

            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var invalidIdReply = factory.Create(new PongResponse("bad")) with
            {
                MessageId = "bad\r\nforged-id",
            };
            var rejectOutcome = await transport!.Deliver(new TransportMessage(invalidIdReply, "test", replyEndpointName, 1)
            {
                InReplyTo = "req-1",
            });
            Assert.Equal(DeliveryDisposition.DeadLettered, rejectOutcome.Disposition);

            var warn2702 = await logs.WaitForRecordAsync(r => r.EventId.Id == 2702, TestAsync.SafetyTimeout);
            Assert.DoesNotContain("\r", warn2702.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("\n", warn2702.Message, StringComparison.Ordinal);
            Assert.Contains("bad??forged-id", warn2702.Message, StringComparison.Ordinal);

            var lateReply = factory.Create(new PongResponse("late"));
            var lateOutcome = await transport.Deliver(new TransportMessage(lateReply, "test", replyEndpointName, 1)
            {
                InReplyTo = "late\r\nforged-reply",
            });
            Assert.Equal(DeliveryDisposition.Acked, lateOutcome.Disposition);

            var debug2701 = await logs.WaitForRecordAsync(r => r.EventId.Id == 2701, TestAsync.SafetyTimeout);
            Assert.DoesNotContain("\r", debug2701.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("\n", debug2701.Message, StringComparison.Ordinal);
            Assert.Contains("late??forged-reply", debug2701.Message, StringComparison.Ordinal);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ReplyConsumer_StartsImmediatelyOnProvision_BeforeRegularConsumers_AndStopsInOrder()
    {
        ReplyBehaviorTransport? transport = null;

        using var host = HostFactory.CreateHost(m =>
        {
            m.AddTransport<ReplyBehaviorTransport>("test", t => transport = t);
            m.AddConsumer<EchoPingConsumer>();
            m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "orders");
            m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "orders");
        });

        await host.StartAsync();
        await host.StopAsync();

        var events = transport!.LifecycleEvents.ToArray();
        var replyProvisionIdx = Array.FindIndex(events, e => e.StartsWith("provision:aster.reply.", StringComparison.Ordinal));
        var replyStartIdx = Array.FindIndex(events, e => e.StartsWith("start-consumer:aster.reply.", StringComparison.Ordinal));
        var ordersStartIdx = Array.IndexOf(events, "start-consumer:orders");
        var ordersStopIdx = Array.IndexOf(events, "stop-consumer:orders");
        var replyStopIdx = Array.FindIndex(events, e => e.StartsWith("stop-consumer:aster.reply.", StringComparison.Ordinal));

        Assert.True(replyProvisionIdx >= 0, string.Join(", ", events));
        Assert.Equal(replyProvisionIdx + 1, replyStartIdx);
        Assert.True(replyStartIdx < ordersStartIdx, string.Join(", ", events));
        Assert.True(ordersStopIdx >= 0 && replyStopIdx >= 0 && ordersStopIdx < replyStopIdx, string.Join(", ", events));
    }

    [Fact]
    public async Task Respond_ConcurrentCallsInSameAttempt_SecondThrowsInvalidOperation()
    {
        var secondErrors = new ConcurrentQueue<Exception>();
        var barrier = new Barrier(2);
        var attemptDone = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<EchoPingConsumer>();
                m.ConfigureEndpoint<EchoPingConsumer>(e => e.Name = "ping-svc");
                m.AddRequestClient<PingRequest, PongResponse>(o => o.Destination = "ping-svc");
            },
            s => s.AddSingleton<Func<ConsumeContext<PingRequest>, Task>>(async ctx =>
            {
                try
                {
                    var t1 = Task.Run(async () =>
                    {
                        barrier.SignalAndWait(TestAsync.SafetyTimeout);
                        try
                        {
                            await ctx.Respond(new PongResponse("r-1"), ctx.CancellationToken);
                        }
                        catch (Exception ex)
                        {
                            secondErrors.Enqueue(ex);
                        }
                    });
                    var t2 = Task.Run(async () =>
                    {
                        barrier.SignalAndWait(TestAsync.SafetyTimeout);
                        try
                        {
                            await ctx.Respond(new PongResponse("r-2"), ctx.CancellationToken);
                        }
                        catch (Exception ex)
                        {
                            secondErrors.Enqueue(ex);
                        }
                    });

                    await Task.WhenAll(t1, t2);
                }
                finally
                {
                    attemptDone.TrySetResult();
                }
            }));

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<PingRequest, PongResponse>>();
            for (var i = 0; i < 16; i++)
            {
                attemptDone = TestAsync.NewTcs();
                var resp = await client.GetResponse(new PingRequest("concurrent-" + i));
                await attemptDone.Task.WaitAsync(TestAsync.SafetyTimeout);

                Assert.True(resp.Key is "r-1" or "r-2");
                Assert.True(secondErrors.TryDequeue(out var err));
                Assert.IsType<InvalidOperationException>(err);
                Assert.Empty(secondErrors);
            }
        }
        finally
        {
            barrier.Dispose();
            await host.StopAsync();
        }
    }
}
