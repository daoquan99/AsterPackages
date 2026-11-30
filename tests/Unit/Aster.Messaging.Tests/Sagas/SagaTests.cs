using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Aster.Messaging.Sagas;
using Aster.Messaging.Tests.Reliability;
using Aster.Messaging.Tests.Telemetry;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace ThirdParty.SagaErrors
{
    public sealed class CustomSagaVendorException : Exception
    {
        public CustomSagaVendorException() : base("saga custom failure") { }
    }
}

namespace Aster.Messaging.Tests.Sagas
{

[Collection(ActivityTestGroup.Name)]
public sealed class SagaTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [AsterMessage("saga.order.submitted", 1)]
    public sealed record OrderSubmitted(string OrderId, decimal Amount, string? Extra = null);

    [AsterMessage("saga.payment.received", 1)]
    public sealed record PaymentReceived(string OrderId, string Reference);

    [AsterMessage("saga.order.cancelled", 1)]
    public sealed record OrderCancelledEvent(string OrderId);

    [AsterMessage("saga.order.audit", 1)]
    public sealed record OrderAuditEvent(string OrderId);

    [AsterMessage("saga.ping.req", 1)]
    public sealed record SagaQueryRequest(string OrderId);

    [AsterMessage("saga.ping.resp", 1)]
    public sealed record SagaQueryResponse(string OrderId, string State);

    public sealed class OrderSagaData
    {
        public decimal Amount { get; set; }
        public List<string> Steps { get; set; } = [];
        public string? Blob { get; set; }
        public int Counter { get; set; }
    }

    public sealed class OrderSagaScript
    {
        public Func<SagaContext<OrderSagaData, OrderSubmitted>, Task>? OnSubmitted { get; set; }
        public Func<SagaContext<OrderSagaData, PaymentReceived>, Task>? OnPayment { get; set; }
        public Func<SagaContext<OrderSagaData, OrderCancelledEvent>, Task>? OnCancelled { get; set; }
        public ConcurrentQueue<(string Event, string State, bool IsNew, string? TenantId, int Attempt)> Calls { get; } = new();
    }

    private sealed class OrderProcessingSaga(OrderSagaScript script) :
        ISagaHandler<OrderSagaData, OrderSubmitted>,
        ISagaHandler<OrderSagaData, PaymentReceived>,
        ISagaHandler<OrderSagaData, OrderCancelledEvent>
    {
        public Task Handle(SagaContext<OrderSagaData, OrderSubmitted> context)
        {
            script.Calls.Enqueue(("submitted", context.CurrentState, context.IsNew, context.TenantId, context.ConsumeContext.Delivery.Attempt));
            if (script.OnSubmitted is not null)
            {
                return script.OnSubmitted(context);
            }

            context.Data.Amount = context.ConsumeContext.Message.Amount;
            context.Data.Steps.Add("submitted");
            context.TransitionTo("awaiting-payment");
            return Task.CompletedTask;
        }

        public Task Handle(SagaContext<OrderSagaData, PaymentReceived> context)
        {
            script.Calls.Enqueue(("payment", context.CurrentState, context.IsNew, context.TenantId, context.ConsumeContext.Delivery.Attempt));
            if (script.OnPayment is not null)
            {
                return script.OnPayment(context);
            }

            context.Data.Steps.Add("paid:" + context.ConsumeContext.Message.Reference);
            context.Complete();
            return Task.CompletedTask;
        }

        public Task Handle(SagaContext<OrderSagaData, OrderCancelledEvent> context)
        {
            script.Calls.Enqueue(("cancelled", context.CurrentState, context.IsNew, context.TenantId, context.ConsumeContext.Delivery.Attempt));
            if (script.OnCancelled is not null)
            {
                return script.OnCancelled(context);
            }

            context.Data.Steps.Add("cancelled");
            context.Complete();
            return Task.CompletedTask;
        }
    }

    private sealed class StartOnlySaga(ConcurrentQueue<int> calls) : ISagaHandler<OrderSagaData, OrderSubmitted>
    {
        public Task Handle(SagaContext<OrderSagaData, OrderSubmitted> context)
        {
            calls.Enqueue(context.ConsumeContext.Delivery.Attempt);
            context.Data.Steps.Add("started");
            context.TransitionTo("active");
            return Task.CompletedTask;
        }
    }

    private sealed class MissingHandlerSaga : ISagaHandler<OrderSagaData, OrderSubmitted>
    {
        public Task Handle(SagaContext<OrderSagaData, OrderSubmitted> context) => Task.CompletedTask;
    }

    private sealed class ExtraHandlerSaga :
        ISagaHandler<OrderSagaData, OrderSubmitted>,
        ISagaHandler<OrderSagaData, PaymentReceived>
    {
        public Task Handle(SagaContext<OrderSagaData, OrderSubmitted> context) => Task.CompletedTask;
        public Task Handle(SagaContext<OrderSagaData, PaymentReceived> context) => Task.CompletedTask;
    }

    private sealed class SagaVendorException : Exception
    {
        public SagaVendorException() : base("saga custom failure") { }
    }

    private sealed class SagaScopeLoggerProvider : ILoggerProvider, ISupportExternalScope
    {
        private readonly object _gate = new();
        private IExternalScopeProvider? _scopes;
        private readonly ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> _records = new();
        private readonly List<(Func<(LogLevel Level, EventId EventId, string Message), bool> Predicate, TaskCompletionSource<(LogLevel Level, EventId EventId, string Message)> Tcs)> _waiters = [];

        public ConcurrentQueue<string> Texts { get; } = new();
        public IReadOnlyList<(LogLevel Level, EventId EventId, string Message)> Records => _records.ToArray();

        public void SetScopeProvider(IExternalScopeProvider scopeProvider) => _scopes = scopeProvider;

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

        public void Dispose() { }

        private sealed class Logger(SagaScopeLoggerProvider owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => owner._scopes?.Push(state);
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                var msg = formatter(state, exception);
                owner.Texts.Enqueue(msg);
                if (state is IEnumerable<KeyValuePair<string, object?>> structured)
                {
                    foreach (var kvp in structured)
                    {
                        owner.Texts.Enqueue(kvp.Key + "=" + kvp.Value);
                    }
                }

                if (exception is not null)
                {
                    owner.Texts.Enqueue(exception.ToString());
                }

                owner._scopes?.ForEachScope((s, t) => t.Enqueue(s?.ToString() ?? string.Empty), owner.Texts);

                var entry = (logLevel, eventId, msg);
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

    private sealed class DualSagaTransportHost
    {
        public static async Task<(IHost Host, PlainScriptedTransport Transport, OrderSagaScript Script, RecordingDeadLetterObserver Observer, SagaScopeLoggerProvider Logs)> StartScriptedAsync(
            Action<AsterMessagingBuilder>? configure = null,
            Action<EndpointConfigurator>? endpoint = null,
            bool addStore = true,
            Action<IServiceCollection>? services = null)
        {
            var script = new OrderSagaScript();
            var observer = new RecordingDeadLetterObserver();
            var logs = new SagaScopeLoggerProvider();
            PlainScriptedTransport? transport = null;

            var host = HostFactory.CreateHost(
                m =>
                {
                    m.AddTransport<PlainScriptedTransport>("scripted", t => transport = t);
                    m.AddDeadLetterObserver<RecordingDeadLetterObserver>();
                    m.AddSaga<OrderProcessingSaga, OrderSagaData>(s =>
                    {
                        s.Name = "order-processing";
                        s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga().InStates(SagaStates.Initial);
                        s.Event<PaymentReceived>(e => e.OrderId).InStates("awaiting-payment");
                        s.Event<OrderCancelledEvent>(e => e.OrderId)
                            .InStates(SagaStates.Initial, "awaiting-payment")
                            .OnUnexpected(SagaUnexpectedEventBehavior.Ignore);
                    });
                    if (endpoint is not null)
                    {
                        m.ConfigureEndpoint<OrderProcessingSaga>(endpoint);
                    }

                    configure?.Invoke(m);
                },
                s =>
                {
                    s.AddSingleton(script);
                    s.AddSingleton(observer);
                    s.AddSingleton<ILoggerProvider>(logs);
                    if (addStore)
                    {
                        s.AddAsterInMemorySagaStore();
                    }

                    services?.Invoke(s);
                });

            await host.StartAsync();
            return (host, transport!, script, observer, logs);
        }
    }

    [Fact]
    public async Task Start_CreatesInstance_InitialState()
    {
        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync();
        try
        {
            script.OnSubmitted = ctx =>
            {
                Assert.True(ctx.IsNew);
                Assert.Equal(SagaStates.Initial, ctx.CurrentState);
                Assert.Equal("order-processing", ctx.SagaName);
                Assert.Equal("ord-1", ctx.CorrelationId);
                Assert.Equal("tenant-1", ctx.TenantId);
                ctx.Data.Amount = ctx.ConsumeContext.Message.Amount;
                // Stay in initial state if TransitionTo is not called.
                return Task.CompletedTask;
            };

            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var env = factory.Create(new OrderSubmitted("ord-1", 99.5m), new MessageOptionsStub { TenantId = "tenant-1" });
            var outcome = await transport.Deliver("order-processing-saga", env);
            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);

            var store = host.Services.GetRequiredService<ISagaStore>();
            var loaded = await store.Load<OrderSagaData>("order-processing", "ord-1", CancellationToken.None);
            Assert.NotNull(loaded);
            Assert.Equal(SagaStates.Initial, loaded.State);
            Assert.Equal(99.5m, loaded.Data.Amount);
            Assert.Equal("tenant-1", loaded.TenantId);
            Assert.Null(loaded.CompletedAtUtc);

            // Mutating loaded.Data must NOT mutate stored JSON state (reference isolation).
            loaded.Data.Amount = 9999m;
            var reloaded = await store.Load<OrderSagaData>("order-processing", "ord-1", CancellationToken.None);
            Assert.Equal(99.5m, reloaded!.Data.Amount);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Transition_PersistedAndLoaded()
    {
        var (host, transport, _, _, _) = await DualSagaTransportHost.StartScriptedAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var store = host.Services.GetRequiredService<ISagaStore>();

            var o1 = await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-2", 50m)));
            Assert.Equal(DeliveryDisposition.Acked, o1.Disposition);

            var afterStart = await store.Load<OrderSagaData>("order-processing", "ord-2", CancellationToken.None);
            Assert.NotNull(afterStart);
            Assert.Equal("awaiting-payment", afterStart.State);
            Assert.Equal(["submitted"], afterStart.Data.Steps);

            var o2 = await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-2", "pay-9")));
            Assert.Equal(DeliveryDisposition.Acked, o2.Disposition);

            var afterPay = await store.Load<OrderSagaData>("order-processing", "ord-2", CancellationToken.None);
            Assert.NotNull(afterPay);
            Assert.Equal(SagaStates.Completed, afterPay.State);
            Assert.Equal(["submitted", "paid:pay-9"], afterPay.Data.Steps);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Complete_SetsCompleted_LateEventPolicyApplied()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 10, 30, 0, TimeSpan.Zero));
        var (host, transport, _, _, logs) = await DualSagaTransportHost.StartScriptedAsync(
            services: s => s.AddSingleton<TimeProvider>(fakeTime));
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-3", 10m)));
            await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-3", "pay-1")));

            var store = host.Services.GetRequiredService<ISagaStore>();
            var completed = await store.Load<OrderSagaData>("order-processing", "ord-3", CancellationToken.None);
            Assert.NotNull(completed);
            Assert.Equal(SagaStates.Completed, completed.State);
            Assert.Equal(fakeTime.GetUtcNow(), completed.CompletedAtUtc);

            // Late event with OnUnexpected(Fault) -> dead-lettered (SagaEventNotAllowedException) and never restarts saga.
            var lateFault = await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-3", 20m)));
            Assert.Equal(DeliveryDisposition.DeadLettered, lateFault.Disposition);
            Assert.IsType<SagaEventNotAllowedException>(lateFault.Exception);

            // Late event with OnUnexpected(Ignore) -> ACKed and logged 3401.
            var lateIgnore = await transport.Deliver("order-processing-saga", factory.Create(new OrderCancelledEvent("ord-3")));
            Assert.Equal(DeliveryDisposition.Acked, lateIgnore.Disposition);
            Assert.Contains(logs.Records, r => r.EventId.Id == 3401 && r.Level == LogLevel.Information);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task UnexpectedEvent_FaultDeadLetters_IgnoreAcks()
    {
        var (host, transport, script, observer, logs) = await DualSagaTransportHost.StartScriptedAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();

            // Missing instance, event does not have StartsSaga -> Fault (default) -> SagaEventNotAllowedException -> DLQ.
            var faultOutcome = await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("missing-1", "ref")));
            Assert.Equal(DeliveryDisposition.DeadLettered, faultOutcome.Disposition);
            Assert.IsType<SagaEventNotAllowedException>(faultOutcome.Exception);
            Assert.Equal(DeadLetterReason.PermanentFailure, Assert.Single(observer.Contexts).Reason);

            // Missing instance, event has OnUnexpected(Ignore) -> ACKed without invoking handler.
            var ignoreOutcome = await transport.Deliver("order-processing-saga", factory.Create(new OrderCancelledEvent("missing-2")));
            Assert.Equal(DeliveryDisposition.Acked, ignoreOutcome.Disposition);
            Assert.Empty(script.Calls);
            Assert.Contains(logs.Records, r => r.EventId.Id == 3401);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("too-long-correlation")]
    [InlineData("bad\nnewline")]
    public async Task InvalidCorrelation_Rejected(string? badCorrelation)
    {
        var actual = badCorrelation == "too-long-correlation" ? new string('x', 129) : badCorrelation;
        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var env = factory.Create(new OrderSubmitted(actual!, 1m));
            var outcome = await transport.Deliver("order-processing-saga", env);

            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
            Assert.Equal("rejected", outcome.Reason);
            Assert.IsType<MessageRejectedException>(outcome.Exception);
            Assert.Empty(script.Calls);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task HandlerThrows_StateNotSaved()
    {
        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync(
            endpoint: e => e.Retry = new RetryPolicyOptions { MaxAttempts = 1 });
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-fail", 10m)));

            script.OnPayment = ctx =>
            {
                ctx.Data.Steps.Add("partial");
                ctx.Complete();
                throw new InvalidOperationException("handler boom");
            };

            var outcome = await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-fail", "r1")));
            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);

            var store = host.Services.GetRequiredService<ISagaStore>();
            var loaded = await store.Load<OrderSagaData>("order-processing", "ord-fail", CancellationToken.None);
            Assert.NotNull(loaded);
            Assert.Equal("awaiting-payment", loaded.State);
            Assert.Equal(["submitted"], loaded.Data.Steps);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Saga_ConcurrentUpdate_BarrierAfterLoad_ExactlyOneConflict_BothApplied()
    {
        var conflicts = 0;
        var bothLoaded = TestAsync.NewTcs();
        var loadedCount = 0;
        var hooks = new SagaTestHooks
        {
            AfterLoad = async attempt =>
            {
                if (attempt == 1)
                {
                    if (Interlocked.Increment(ref loadedCount) == 2)
                    {
                        bothLoaded.TrySetResult();
                    }

                    await bothLoaded.Task.WaitAsync(TestAsync.SafetyTimeout);
                }
            },
            OnConcurrencyConflict = () => Interlocked.Increment(ref conflicts),
        };

        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync(
            endpoint: e => e.Retry = new RetryPolicyOptions
            {
                MaxAttempts = 5,
                InitialDelay = TimeSpan.Zero,
                MaxDelay = TimeSpan.Zero,
                JitterFactor = 0,
            },
            services: s => s.AddSingleton(hooks));

        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            // Seed initial instance without barrier (set count to 2 so first load doesn't block).
            Volatile.Write(ref loadedCount, 10);
            bothLoaded.TrySetResult();
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-race", 10m)));

            // Reset barrier for the two concurrent updates.
            bothLoaded = TestAsync.NewTcs();
            Volatile.Write(ref loadedCount, 0);

            script.OnPayment = ctx =>
            {
                ctx.Data.Counter += 1;
                ctx.Data.Steps.Add(ctx.ConsumeContext.Message.Reference);
                ctx.TransitionTo("awaiting-payment");
                return Task.CompletedTask;
            };

            var t1 = transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-race", "p1")));
            var t2 = transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-race", "p2")));
            var outcomes = await Task.WhenAll(t1, t2);

            Assert.All(outcomes, o => Assert.Equal(DeliveryDisposition.Acked, o.Disposition));
            Assert.Equal(1, conflicts);

            var store = host.Services.GetRequiredService<ISagaStore>();
            var final = await store.Load<OrderSagaData>("order-processing", "ord-race", CancellationToken.None);
            Assert.NotNull(final);
            Assert.Equal(2, final.Data.Counter);
            Assert.Contains("p1", final.Data.Steps);
            Assert.Contains("p2", final.Data.Steps);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task ConcurrentStarts_ExactlyOneInstance()
    {
        var conflicts = 0;
        var bothLoaded = TestAsync.NewTcs();
        var loadedCount = 0;
        var hooks = new SagaTestHooks
        {
            AfterLoad = async attempt =>
            {
                if (attempt == 1)
                {
                    if (Interlocked.Increment(ref loadedCount) == 2)
                    {
                        bothLoaded.TrySetResult();
                    }

                    await bothLoaded.Task.WaitAsync(TestAsync.SafetyTimeout);
                }
            },
            OnConcurrencyConflict = () => Interlocked.Increment(ref conflicts),
        };

        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync(
            endpoint: e => e.Retry = new RetryPolicyOptions
            {
                MaxAttempts = 5,
                InitialDelay = TimeSpan.Zero,
                MaxDelay = TimeSpan.Zero,
                JitterFactor = 0,
            },
            services: s => s.AddSingleton(hooks));

        try
        {
            script.OnSubmitted = ctx =>
            {
                ctx.Data.Counter++;
                ctx.TransitionTo(SagaStates.Initial == ctx.CurrentState ? "started" : ctx.CurrentState);
                return Task.CompletedTask;
            };

            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var t1 = transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-start-race", 5m)));
            var t2 = transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-start-race", 5m)));
            var outcomes = await Task.WhenAll(t1, t2);

            Assert.Equal(1, conflicts);
            Assert.Equal(1, outcomes.Count(o => o.Disposition == DeliveryDisposition.Acked));
            Assert.Equal(1, outcomes.Count(o => o.Disposition == DeliveryDisposition.DeadLettered && o.Exception is SagaEventNotAllowedException));

            var store = host.Services.GetRequiredService<ISagaStore>();
            var instance = await store.Load<OrderSagaData>("order-processing", "ord-start-race", CancellationToken.None);
            Assert.NotNull(instance);
            Assert.Equal(1, instance.Data.Counter);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Saga_SecondStartWithoutInStates_EventNotAllowed_DeadLettered()
    {
        var calls = new ConcurrentQueue<int>();
        var conflicts = 0;
        var bothLoaded = TestAsync.NewTcs();
        var loadedCount = 0;
        PlainScriptedTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<PlainScriptedTransport>("scripted", t => transport = t);
                m.AddSaga<StartOnlySaga, OrderSagaData>(s =>
                {
                    s.Name = "start-only";
                    s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga();
                });
                m.ConfigureEndpoint<StartOnlySaga>(e => e.Name = "start-only");
            },
            s =>
            {
                s.AddSingleton(calls);
                s.AddAsterInMemorySagaStore();
                s.AddSingleton(new SagaTestHooks
                {
                    AfterLoad = async attempt =>
                    {
                        if (attempt == 1)
                        {
                            if (Interlocked.Increment(ref loadedCount) == 2)
                            {
                                bothLoaded.TrySetResult();
                            }

                            await bothLoaded.Task.WaitAsync(TestAsync.SafetyTimeout);
                        }
                    },
                    OnConcurrencyConflict = () => Interlocked.Increment(ref conflicts),
                });
            });

        await host.StartAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var t1 = transport!.Deliver("start-only", factory.Create(new OrderSubmitted("c-1", 1m)));
            var t2 = transport.Deliver("start-only", factory.Create(new OrderSubmitted("c-1", 1m)));
            var outcomes = await Task.WhenAll(t1, t2);

            Assert.Equal(1, conflicts);
            Assert.Equal(1, outcomes.Count(o => o.Disposition == DeliveryDisposition.Acked));
            var dlq = Assert.Single(outcomes, o => o.Disposition == DeliveryDisposition.DeadLettered);
            Assert.IsType<SagaEventNotAllowedException>(dlq.Exception);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task DataTooLarge_Permanent()
    {
        var (host, transport, script, observer, _) = await DualSagaTransportHost.StartScriptedAsync();
        try
        {
            script.OnSubmitted = ctx =>
            {
                ctx.Data.Blob = new string('B', 1_100_000);
                ctx.TransitionTo("oversized");
                return Task.CompletedTask;
            };

            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var outcome = await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-big", 1m)));

            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
            Assert.IsType<SagaDataTooLargeException>(outcome.Exception);
            Assert.Single(script.Calls); // Permanent: not retried despite default MaxAttempts = 5.
            Assert.Equal(DeadLetterReason.PermanentFailure, Assert.Single(observer.Contexts).Reason);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Saga_SameCorrelationDifferentTenant_Rejected_And_NullTenantAccepted()
    {
        var (host, transport, _, _, logs) = await DualSagaTransportHost.StartScriptedAsync();
        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();

            // Tenant A starts, Tenant B rejected (and null rejected).
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-t1", 1m), new MessageOptionsStub { TenantId = "tenant-a" }));
            var mismatch = await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-t1", "p"), new MessageOptionsStub { TenantId = "tenant-b" }));
            Assert.Equal(DeliveryDisposition.DeadLettered, mismatch.Disposition);
            Assert.Equal("rejected", mismatch.Reason);
            Assert.IsType<MessageRejectedException>(mismatch.Exception);
            Assert.Contains(logs.Records, r => r.EventId.Id == 3403 && r.Level == LogLevel.Warning);

            // Null tenant on both start and follow-up accepted.
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-null", 1m)));
            var nullFollowUp = await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-null", "p")));
            Assert.Equal(DeliveryDisposition.Acked, nullFollowUp.Disposition);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Saga_TenantNotLogged()
    {
        var (host, transport, _, _, logs) = await DualSagaTransportHost.StartScriptedAsync();
        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);

        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var logger = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("saga-privacy");

            var startOpts = new MessageOptionsStub { TenantId = Sentinel };
            startOpts.Headers["x-user"] = Sentinel;
            var wrongOpts = new MessageOptionsStub { TenantId = Sentinel + "-other" };
            wrongOpts.Headers["x-user"] = Sentinel;

            using (logger.BeginScope("saga-scope"))
            {
                await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-priv", 1m, Sentinel), startOpts));
                await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-priv", Sentinel), wrongOpts));
            }

            Assert.Contains(logs.Records, r => r.EventId.Id == 3403);
            Assert.DoesNotContain(logs.Texts, t => t.Contains(Sentinel, StringComparison.Ordinal));
            Assert.DoesNotContain(capture.Activities, a =>
                a.DisplayName.Contains(Sentinel, StringComparison.Ordinal)
                || a.TagObjects.Any(t => t.Value?.ToString()?.Contains(Sentinel, StringComparison.Ordinal) == true));
            Assert.DoesNotContain(capture.Measurements, m =>
                m.Tags.Any(t => t.Value?.ToString()?.Contains(Sentinel, StringComparison.Ordinal) == true));
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task SagaEndpoint_DefaultMaxAttempts5()
    {
        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync();
        try
        {
            script.OnSubmitted = _ => throw new TimeoutException("transient");
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var outcome = await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-5", 1m)));

            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
            Assert.Equal(5, script.Calls.Count);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Saga_Telemetry_SpansAndMetrics_Emitted()
    {
        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync(
            endpoint: e => e.Retry = new RetryPolicyOptions { MaxAttempts = 1 });
        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        using var capture = new TelemetryCapture(runtime);

        try
        {
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-tel", 10m)));
            await transport.Deliver("order-processing-saga", factory.Create(new PaymentReceived("ord-tel", "pay")));
            await transport.Deliver("order-processing-saga", factory.Create(new OrderCancelledEvent("ord-tel")));

            // Faulted transition with custom saga exception in third-party namespace (saga assembly must be allowed in error.type).
            script.OnSubmitted = _ => throw new ThirdParty.SagaErrors.CustomSagaVendorException();
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-tel-err", 10m)));

            var sagaSpans = capture.ByKind(ActivityKind.Internal).Where(a => a.DisplayName == "saga order-processing").ToArray();
            Assert.Equal(4, sagaSpans.Length);

            var transitions = capture.Instrument("aster.messaging.saga.transitions");
            Assert.Equal(4, transitions.Count);
            Assert.Equal(new[] { "started", "completed", "ignored", "faulted" }, transitions.Select(m => (string?)TelemetryCapture.Tag(m, "outcome")).ToArray());
            Assert.All(transitions, m => Assert.Equal("order-processing", TelemetryCapture.Tag(m, "saga")));

            var dlq = Assert.Single(capture.Instrument("aster.messaging.dead_letters"));
            Assert.Equal(typeof(ThirdParty.SagaErrors.CustomSagaVendorException).FullName, TelemetryCapture.Tag(dlq, "error.type"));
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Saga_ConfigurationAndStoreValidation_Errors()
    {
        // 1. Event without handler + handler without event + no StartsSaga.
        var services1 = new ServiceCollection();
        var ex1 = Assert.Throws<MessagingConfigurationException>(() => services1.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddSaga<MissingHandlerSaga, OrderSagaData>(s =>
            {
                s.Event<OrderSubmitted>(e => e.OrderId).InStates("active");
                s.Event<PaymentReceived>(e => e.OrderId).InStates("active");
            });
            m.AddSaga<ExtraHandlerSaga, OrderSagaData>(s =>
            {
                s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga();
            });
        }));
        Assert.True(ex1.Errors.Count >= 3, string.Join(Environment.NewLine, ex1.Errors));

        // 2. Event with neither StartsSaga nor InStates.
        var services2 = new ServiceCollection();
        var ex2 = Assert.Throws<MessagingConfigurationException>(() => services2.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddSaga<MissingHandlerSaga, OrderSagaData>(s =>
            {
                s.Event<OrderSubmitted>(e => e.OrderId);
            });
        }));
        Assert.NotEmpty(ex2.Errors);

        // 3. Missing ISagaStore at StartAsync.
        using var noStoreHost = HostFactory.CreateHost(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddSaga<MissingHandlerSaga, OrderSagaData>(s =>
                s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga());
        });
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => noStoreHost.StartAsync());

        // 4. Two ISagaStores claiming same saga at StartAsync.
        using var twoStoreHost = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddSaga<MissingHandlerSaga, OrderSagaData>(s =>
                    s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga());
            },
            s =>
            {
                s.AddAsterInMemorySagaStore();
                s.AddAsterInMemorySagaStore(o => o.Sagas.Add(typeof(MissingHandlerSaga)));
            });
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => twoStoreHost.StartAsync());
    }

    [Theory]
    [InlineData(SagaStates.Initial)]
    [InlineData(SagaStates.Completed)]
    [InlineData("INVALID_UPPER")]
    [InlineData("")]
    [InlineData("too-long")]
    public async Task Saga_TransitionTo_InvalidOrReservedState_ThrowsInvalidOperation(string targetState)
    {
        var actual = targetState == "too-long" ? new string('a', 129) : targetState;
        Exception? observed = null;

        var (host, transport, script, _, _) = await DualSagaTransportHost.StartScriptedAsync(
            endpoint: e => e.Retry = new RetryPolicyOptions { MaxAttempts = 1 });
        try
        {
            script.OnSubmitted = ctx =>
            {
                try
                {
                    ctx.TransitionTo(actual);
                }
                catch (Exception ex)
                {
                    observed = ex;
                    throw;
                }

                return Task.CompletedTask;
            };

            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-bad-state", 1m)));
            Assert.IsType<InvalidOperationException>(observed);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task Saga_DefaultNaming_StoreScoping_MaxAttemptsOverride_And_BufferedRespondOnRetry()
    {
        var logs = new SagaScopeLoggerProvider();
        var attempt = 0;

        // Test 1: DefaultRetry.MaxAttempts = 7 -> saga gets 7 attempts; ConfigureEndpoint overrides endpoint name;
        // default SagaName strips "Saga" suffix -> "order-processing"; two disjoint InMemorySagaStores work together.
        PlainScriptedTransport? transport1 = null;
        using var host1 = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<PlainScriptedTransport>("scripted", t => transport1 = t);
                m.DefaultRetry.MaxAttempts = 7;
                m.DefaultRetry.InitialDelay = TimeSpan.Zero;
                m.DefaultRetry.MaxDelay = TimeSpan.Zero;
                m.DefaultRetry.JitterFactor = 0;
                m.AddSaga<OrderProcessingSaga, OrderSagaData>(s =>
                {
                    s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga();
                    s.Event<PaymentReceived>(e => e.OrderId).InStates("awaiting-payment");
                    s.Event<OrderCancelledEvent>(e => e.OrderId).InStates("awaiting-payment");
                });
                m.ConfigureEndpoint<OrderProcessingSaga>(e => e.Name = "custom-saga-ep");
            },
            s =>
            {
                s.AddSingleton(new OrderSagaScript { OnSubmitted = _ => throw new TimeoutException("transient") });
                s.AddAsterInMemorySagaStore(o => o.Sagas.Add(typeof(OrderProcessingSaga)));
                s.AddAsterInMemorySagaStore(o => o.Sagas.Add(typeof(StartOnlySaga)));
            });

        await host1.StartAsync();
        try
        {
            var topology = host1.Services.GetRequiredService<IMessagingTopology>();
            Assert.Equal("custom-saga-ep", Assert.Single(topology.Endpoints).Name);
            var factory = host1.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var outcome = await transport1!.Deliver("custom-saga-ep", factory.Create(new OrderSubmitted("ord-7", 1m)));
            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
            Assert.Equal(7, host1.Services.GetRequiredService<OrderSagaScript>().Calls.Count);
        }
        finally
        {
            await host1.StopAsync();
        }

        // Test 2: Explicit MaxAttempts = 1 logs Warning 3402.
        using var host2 = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddSaga<OrderProcessingSaga, OrderSagaData>(s =>
                {
                    s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga();
                    s.Event<PaymentReceived>(e => e.OrderId).InStates("awaiting-payment");
                    s.Event<OrderCancelledEvent>(e => e.OrderId).InStates("awaiting-payment");
                });
                m.ConfigureEndpoint<OrderProcessingSaga>(e => e.Retry = new RetryPolicyOptions { MaxAttempts = 1 });
            },
            s =>
            {
                s.AddSingleton(new OrderSagaScript());
                s.AddAsterInMemorySagaStore();
                s.AddSingleton<ILoggerProvider>(logs);
            });

        await host2.StartAsync();
        try
        {
            Assert.Contains(logs.Records, r => r.EventId.Id == 3402 && r.Level == LogLevel.Warning);
        }
        finally
        {
            await host2.StopAsync();
        }

        // Test 3: Saga + Request/Reply buffered response on retry.
        using var host3 = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddSaga<OrderProcessingSaga, OrderSagaData>(s =>
                {
                    s.Event<OrderSubmitted>(e => e.OrderId).StartsSaga();
                    s.Event<PaymentReceived>(e => e.OrderId).InStates("awaiting-payment");
                    s.Event<OrderCancelledEvent>(e => e.OrderId).InStates("awaiting-payment");
                });
                m.ConfigureEndpoint<OrderProcessingSaga>(e =>
                {
                    e.Name = "saga-rr";
                    e.Retry = new RetryPolicyOptions
                    {
                        MaxAttempts = 2,
                        InitialDelay = TimeSpan.Zero,
                        MaxDelay = TimeSpan.Zero,
                        JitterFactor = 0,
                    };
                });
                m.AddRequestClient<OrderSubmitted, OrderCancelledEvent>(o => o.Destination = "saga-rr");
            },
            s =>
            {
                s.AddSingleton(new OrderSagaScript
                {
                    OnSubmitted = async ctx =>
                    {
                        var current = Interlocked.Increment(ref attempt);
                        await ctx.ConsumeContext.Respond(new OrderCancelledEvent($"attempt-{current}"), ctx.ConsumeContext.CancellationToken);
                        if (current == 1)
                        {
                            throw new TimeoutException("retry attempt 1");
                        }

                        ctx.TransitionTo("awaiting-payment");
                    },
                });
                s.AddAsterInMemorySagaStore();
            });

        await host3.StartAsync();
        try
        {
            var client = host3.Services.GetRequiredService<IRequestClient<OrderSubmitted, OrderCancelledEvent>>();
            var reply = await client.GetResponse(new OrderSubmitted("ord-rr", 10m));
            Assert.Equal("attempt-2", reply.OrderId);
        }
        finally
        {
            await host3.StopAsync();
        }
    }

    private sealed class MessageOptionsStub : MessageOptions;

    private sealed class EarlyStoppingRetryPolicy(int maxRetriesBeforeNull) : IRetryPolicy
    {
        public TimeSpan? GetRetryDelay(int failedAttempt, Exception exception) =>
            failedAttempt <= maxRetriesBeforeNull ? TimeSpan.Zero : null;
    }

    [Fact]
    public async Task InMemorySagaStore_DuplicateInsert_ConcurrencyExceptionOmitsCorrelationId()
    {
        var store = new InMemorySagaStore([]);
        var sensitiveCorrelationId = Sentinel + "-corr-secret";
        var instance = new SagaInstance<OrderSagaData>(
            "order-processing",
            sensitiveCorrelationId,
            SagaStates.Initial,
            new OrderSagaData { Amount = 42m },
            completedAtUtc: null,
            concurrencyToken: null,
            tenantId: null);

        await store.Insert(instance, CancellationToken.None);

        var ex = await Assert.ThrowsAsync<SagaConcurrencyException>(() =>
            store.Insert(instance, CancellationToken.None));

        Assert.DoesNotContain(Sentinel, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task SagaEndpoint_GlobalUseRetryPolicy_ExponentialLowMaxAttempts_RaisedTo5()
    {
        var (host, transport, script, _, logs) = await DualSagaTransportHost.StartScriptedAsync(
            configure: m => m.UseRetryPolicy(new ExponentialBackoffRetryPolicy(new RetryPolicyOptions
            {
                MaxAttempts = 1,
                InitialDelay = TimeSpan.Zero,
                MaxDelay = TimeSpan.Zero,
                JitterFactor = 0,
            })));

        try
        {
            script.OnSubmitted = _ => throw new TimeoutException("transient");
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var outcome = await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-global-exp", 1m)));

            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
            Assert.Equal(5, script.Calls.Count);
            Assert.DoesNotContain(logs.Records, r => r.EventId.Id == 3402);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }

    [Fact]
    public async Task SagaEndpoint_GlobalUseRetryPolicy_CustomPolicyStoppingEarly_RaisedTo5()
    {
        var (host, transport, script, _, logs) = await DualSagaTransportHost.StartScriptedAsync(
            configure: m =>
            {
                m.DefaultRetry.InitialDelay = TimeSpan.Zero;
                m.DefaultRetry.MaxDelay = TimeSpan.Zero;
                m.DefaultRetry.JitterFactor = 0;
                m.UseRetryPolicy(new EarlyStoppingRetryPolicy(maxRetriesBeforeNull: 1));
            });

        try
        {
            script.OnSubmitted = _ => throw new TimeoutException("transient");
            var factory = host.Services.GetRequiredService<IMessageEnvelopeFactory>();
            var outcome = await transport.Deliver("order-processing-saga", factory.Create(new OrderSubmitted("ord-global-custom", 1m)));

            Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
            Assert.Equal(5, script.Calls.Count);
            Assert.DoesNotContain(logs.Records, r => r.EventId.Id == 3402);
        }
        finally
        {
            await host.StopAsync();
            host.Dispose();
        }
    }
}
}
