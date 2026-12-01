using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Testcontainers.Kafka;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

public sealed class KafkaE2EFixture : IAsyncLifetime
{
    public const string KafkaImage = "confluentinc/cp-kafka:7.9.0";
    public static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(60);

    private readonly KafkaContainer _container = new KafkaBuilder(KafkaImage)
        .WithKRaft()
        .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .WithCleanUp(true)
        .Build();

    public string BootstrapServers { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await _container.StartAsync(cts.Token);
        BootstrapServers = new Uri(_container.GetBootstrapAddress()).Authority;
    }

    public async Task DisposeAsync()
    {
        await _container.DisposeAsync();
    }
}

[Collection(SqlServerTestGroup.Name)]
public sealed class W3EndToEndTests(
    SqlServerContainerFixture sqlFixture,
    KafkaE2EFixture kafkaFixture) : IClassFixture<KafkaE2EFixture>
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";
    private static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(15);

    [Fact]
    public async Task CrashBeforeCommit_Redelivered_InboxSuppresses()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var endpointName = $"e2e-kafka-inbox-{Guid.NewGuid():N}";
        var groupPrefix = $"e2e.kafka.{Guid.NewGuid():N}.";
        var groupId = $"{groupPrefix}{endpointName}";
        var messageId = $"kafka-crash-msg-{Guid.NewGuid():N}";
        var orderId = Guid.NewGuid();
        var orderNumber = $"ORD-K-{Guid.NewGuid():N}"[..20];

        var consumerRuns = 0;
        var sqlCommitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var readyToCrash = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var host1 = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new InboxTestHooks
                {
                    AfterCommit = () =>
                    {
                        sqlCommitted.TrySetResult();
                        return Task.CompletedTask;
                    },
                });
                services.AddSingleton(new KafkaCrashControl(readyToCrash));
                services.AddSingleton(new KafkaInventoryCounter(() => Interlocked.Increment(ref consumerRuns)));

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<KafkaTransport>("kafka", t =>
                    {
                        t.BootstrapServers(kafkaFixture.BootstrapServers);
                        t.ConsumerGroupPrefix = groupPrefix;
                        t.DefaultPartitionCount = 1;
                        t.CommitInterval = TimeSpan.FromSeconds(60);
                    });
                    m.AddConsumer<E2EKafkaInventoryConsumer>();
                    m.ConfigureEndpoint<E2EKafkaInventoryConsumer>(e => e.Name = endpointName);
                    m.UseConsumeMiddleware<CrashBeforeKafkaOffsetCommitMiddleware>(ConsumeMiddlewarePosition.Outer);
                });

                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(E2EKafkaInventoryConsumer)));
            })
            .Build();

        var host1Disposed = false;
        await host1.StartAsync();
        try
        {
            var sendEndpoint = await host1.Services.GetRequiredService<ISendEndpointProvider>()
                .GetSendEndpoint(new EndpointAddress(endpointName));
            await sendEndpoint.Send(
                new OrderCreatedEvent(orderId, orderNumber, 125.50m),
                new SendOptions { MessageId = messageId });

            await sqlCommitted.Task.WaitAsync(KafkaE2EFixture.SafetyTimeout);
            await readyToCrash.Task.WaitAsync(KafkaE2EFixture.SafetyTimeout);

            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));

            // Dispose aborts in-flight handling -> middleware throws SimulatedCrashException ->
            // PartitionWorker abandons without StoreOffset and closes without committing offset.
            await ((IAsyncDisposable)host1).DisposeAsync().AsTask().WaitAsync(KafkaE2EFixture.SafetyTimeout);
            host1Disposed = true;
        }
        finally
        {
            if (!host1Disposed)
            {
                await ((IAsyncDisposable)host1).DisposeAsync().AsTask().WaitAsync(KafkaE2EFixture.SafetyTimeout);
            }
        }

        Assert.True(
            await ReadCommittedOffsetAsync(kafkaFixture.BootstrapServers, groupId, endpointName, 0) < 0,
            "Kafka offset must remain uncommitted after simulated crash before offset commit.");

        // Second transport/consumer in the same consumer group receives the redelivered message,
        // SQL inbox suppresses the duplicate business effect, and the message is acked & offset committed.
        var host2Acked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var host2Logs = new ScopeCapturingLoggerProvider();

        using var host2 = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(host2Logs);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new KafkaInventoryCounter(() => Interlocked.Increment(ref consumerRuns)));
                services.AddSingleton(new OuterSuccessSignal(() => host2Acked.TrySetResult()));

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<KafkaTransport>("kafka", t =>
                    {
                        t.BootstrapServers(kafkaFixture.BootstrapServers);
                        t.ConsumerGroupPrefix = groupPrefix;
                        t.DefaultPartitionCount = 1;
                        t.CommitInterval = TimeSpan.FromSeconds(60);
                    });
                    m.AddConsumer<E2EKafkaInventoryConsumer>();
                    m.ConfigureEndpoint<E2EKafkaInventoryConsumer>(e => e.Name = endpointName);
                    m.UseConsumeMiddleware<OuterSuccessMiddleware>(ConsumeMiddlewarePosition.Outer);
                });

                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(E2EKafkaInventoryConsumer)));
            })
            .Build();

        await host2.StartAsync();
        try
        {
            await host2Acked.Task.WaitAsync(KafkaE2EFixture.SafetyTimeout);

            var deadLetters = await host2.Services.GetRequiredService<IDeadLetterAdmin>()
                .Inspect("kafka", endpointName, 10);
            Assert.Empty(deadLetters);
        }
        finally
        {
            await host2.StopAsync();
        }

        Assert.Equal(1, Volatile.Read(ref consumerRuns));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        Assert.Contains(host2Logs.Records, r => r.EventId.Id == 2009 && r.Level == LogLevel.Debug);
        Assert.Equal(1L, await ReadCommittedOffsetAsync(kafkaFixture.BootstrapServers, groupId, endpointName, 0));
    }

    [Fact]
    public async Task Respond_ThenCommitFails_NoResponseSent()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2028, 6, 1, 9, 0, 0, TimeSpan.Zero));
        var endpointName = $"e2e-rr-b2-{Guid.NewGuid():N}";
        var handlerCalls = 0;
        var beforeCommitAttempts = 0;
        var bufferedSends = 0;
        var retryArmed = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);

        var inboxHooks = new InboxTestHooks
        {
            BeforeCommit = () =>
            {
                if (Interlocked.Increment(ref beforeCommitAttempts) == 1)
                {
                    throw new InvalidOperationException("Simulated SQL commit failure after Respond().");
                }

                return Task.CompletedTask;
            },
        };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton<TimeProvider>(fakeTime);
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(inboxHooks);
                services.AddSingleton(new ResponderCounter(() => Interlocked.Increment(ref handlerCalls)));

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<SqlInboxResponderConsumer>();
                    m.ConfigureEndpoint<SqlInboxResponderConsumer>(e =>
                    {
                        e.Name = endpointName;
                        e.Retry = new RetryPolicyOptions
                        {
                            MaxAttempts = 2,
                            InitialDelay = TimeSpan.FromSeconds(1),
                            MaxDelay = TimeSpan.FromSeconds(1),
                            JitterFactor = 0,
                        };
                    });
                    m.AddRequestClient<OrderCreatedEvent, StockReservedEvent>(o =>
                    {
                        o.Destination = endpointName;
                        o.DefaultTimeout = TimeSpan.FromSeconds(30);
                    });
                });

                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(SqlInboxResponderConsumer)));
            })
            .Build();

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        runtime.TestHooks = new MessagingRuntimeTestHooks
        {
            OnRetryDelayArmed = delay => retryArmed.TrySetResult(delay),
            BeforeSendBufferedResponses = () =>
            {
                Interlocked.Increment(ref bufferedSends);
                return Task.CompletedTask;
            },
        };

        long lateResponses = 0;
        long replyFailures = 0;
        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, runtime.Telemetry.Meter)
                    && (instrument.Name == "aster.messaging.request.late_responses"
                        || instrument.Name == "aster.messaging.request.reply_failures"))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
        {
            if (instrument.Name == "aster.messaging.request.late_responses")
            {
                Interlocked.Add(ref lateResponses, value);
            }
            else if (instrument.Name == "aster.messaging.request.reply_failures")
            {
                Interlocked.Add(ref replyFailures, value);
            }
        });
        meterListener.Start();

        await host.StartAsync();
        try
        {
            var client = host.Services.GetRequiredService<IRequestClient<OrderCreatedEvent, StockReservedEvent>>();
            var orderId = Guid.NewGuid();
            var requestTask = client.GetResponse(new OrderCreatedEvent(orderId, "ORD-B2-1", 42m));

            // Attempt 1 throws in InboxTestHooks.BeforeCommit after Respond(), rolling back SQL and discarding the buffered response.
            var delay = await retryArmed.Task.WaitAsync(DefaultTimeout);

            Assert.Equal(1, Volatile.Read(ref handlerCalls));
            Assert.Equal(0, Volatile.Read(ref bufferedSends));
            Assert.False(requestTask.IsCompleted);
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));

            // Advance FakeTimeProvider to trigger attempt 2, which commits cleanly and sends exactly one response.
            fakeTime.Advance(delay);
            var response = await requestTask.WaitAsync(DefaultTimeout);

            Assert.Equal(orderId, response.OrderId);
            Assert.Equal("attempt-2", response.OrderNumber);
            Assert.Equal(2, Volatile.Read(ref handlerCalls));
            Assert.Equal(1, Volatile.Read(ref bufferedSends));
            Assert.Equal(0L, Interlocked.Read(ref lateResponses));
            Assert.Equal(0L, Interlocked.Read(ref replyFailures));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ConcurrentEventsSameCorrelation_NoLostUpdate()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var endpointName = $"e2e-saga-conc-{Guid.NewGuid():N}";
        var barrierActive = 0;
        var loadedCount = 0;
        var bothLoaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var conflicts = 0;
        var seededDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completedSteps = 0;
        var bothStepsDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deadLetterCount = 0;

        var sagaHooks = new SagaTestHooks
        {
            AfterLoad = async attempt =>
            {
                if (Volatile.Read(ref barrierActive) == 1 && attempt == 1)
                {
                    if (Interlocked.Increment(ref loadedCount) == 2)
                    {
                        bothLoaded.TrySetResult();
                    }

                    await bothLoaded.Task.WaitAsync(DefaultTimeout);
                }
            },
            OnConcurrencyConflict = () => Interlocked.Increment(ref conflicts),
        };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<W3E2ESagaDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(sagaHooks);
                services.AddSingleton(new DeadLetterCounter(() => Interlocked.Increment(ref deadLetterCount)));
                services.AddSingleton(new SagaStepObserver(
                    () => seededDone.TrySetResult(),
                    () =>
                    {
                        if (Interlocked.Increment(ref completedSteps) == 2)
                        {
                            bothStepsDone.TrySetResult();
                        }
                    }));

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddSaga<ConcurrentOrderSaga, W3E2ESagaData>(s =>
                    {
                        s.Name = "w3-e2e-concurrent";
                        s.Event<W3SagaStartEvent>(e => e.CorrelationId).StartsSaga().InStates(SagaStates.Initial);
                        s.Event<W3SagaStepEvent>(e => e.CorrelationId).InStates("active");
                    });
                    m.ConfigureEndpoint<ConcurrentOrderSaga>(e =>
                    {
                        e.Name = endpointName;
                        e.ConcurrentMessageLimit = 2;
                        e.Retry = new RetryPolicyOptions { MaxAttempts = 5 };
                    });
                    m.AddDeadLetterObserver<CountingDeadLetterObserver>();
                    m.UseConsumeMiddleware<SagaStepCompletionMiddleware>(ConsumeMiddlewarePosition.Outer);
                });

                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<W3E2ESagaDbContext>(o => o.Consumers.Add(typeof(ConcurrentOrderSaga)));
                services.AddAsterSagaStore<W3E2ESagaDbContext>(o => o.Sagas.Add(typeof(ConcurrentOrderSaga)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string correlationId = "corr-e2e-race";

            // Seed the saga instance cleanly before activating the AfterLoad barrier.
            await publisher.Publish(new W3SagaStartEvent(correlationId));
            await seededDone.Task.WaitAsync(DefaultTimeout);

            Volatile.Write(ref barrierActive, 1);

            await Task.WhenAll(
                publisher.Publish(new W3SagaStepEvent(correlationId, "step-alpha")),
                publisher.Publish(new W3SagaStepEvent(correlationId, "step-beta")));

            await bothStepsDone.Task.WaitAsync(DefaultTimeout);

            Assert.Equal(1, Volatile.Read(ref conflicts));
            Assert.Equal(0, Volatile.Read(ref deadLetterCount));
            Assert.Equal(3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));

            await using var verifyScope = host.Services.CreateAsyncScope();
            var store = verifyScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));
            var final = await store.Load<W3E2ESagaData>("w3-e2e-concurrent", correlationId, CancellationToken.None);

            Assert.NotNull(final);
            Assert.Equal("active", final.State);
            Assert.Equal(2, final.Data.TotalSteps);
            Assert.Contains("step-alpha", final.Data.AppliedSteps);
            Assert.Contains("step-beta", final.Data.AppliedSteps);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Saga_SecondStartWithoutInStates_EventNotAllowed_DeadLettered()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var endpointName = $"e2e-q25-startonly-{Guid.NewGuid():N}";
        var firstCommitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deadLettered = new TaskCompletionSource<DeadLetterContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerRuns = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<W3E2ESagaDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new StartOnlySagaState(() => Interlocked.Increment(ref handlerRuns)));
                services.AddSingleton(new OuterSuccessSignal(() => firstCommitted.TrySetResult()));
                services.AddSingleton(deadLettered);

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddSaga<StartOnlyE2ESaga, W3E2ESagaData>(s =>
                    {
                        s.Name = "w3-e2e-start-only";
                        s.Event<W3StartOnlyEvent>(e => e.CorrelationId).StartsSaga();
                    });
                    m.ConfigureEndpoint<StartOnlyE2ESaga>(e => e.Name = endpointName);
                    m.AddDeadLetterObserver<CapturingDeadLetterObserver>();
                    m.UseConsumeMiddleware<OuterSuccessMiddleware>(ConsumeMiddlewarePosition.Outer);
                });

                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<W3E2ESagaDbContext>(o => o.Consumers.Add(typeof(StartOnlyE2ESaga)));
                services.AddAsterSagaStore<W3E2ESagaDbContext>(o => o.Sagas.Add(typeof(StartOnlyE2ESaga)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string correlationId = "corr-q25-dup-start";

            await publisher.Publish(new W3StartOnlyEvent(correlationId, "first"));
            await firstCommitted.Task.WaitAsync(DefaultTimeout);

            var versionBefore = await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-start-only", correlationId);
            Assert.NotNull(versionBefore);

            // Second start event when StartsSaga() did not declare InStates("active") -> SagaEventNotAllowedException -> DLQ.
            await publisher.Publish(new W3StartOnlyEvent(correlationId, "second-should-dlq"));
            var dlqContext = await deadLettered.Task.WaitAsync(DefaultTimeout);

            Assert.Equal(DeadLetterReason.PermanentFailure, dlqContext.Reason);
            Assert.Equal(typeof(SagaEventNotAllowedException).FullName, dlqContext.ExceptionType);
            Assert.Equal(1, dlqContext.Attempts);

            var admin = host.Services.GetRequiredService<IDeadLetterAdmin>();
            var inspected = await WaitForDeadLettersAsync(admin, "mem", endpointName, expectedCount: 1);
            var dlqEntry = Assert.Single(inspected);
            Assert.Equal("consumer-faulted", dlqEntry.Reason);
            Assert.Equal(typeof(SagaEventNotAllowedException).FullName, dlqEntry.ExceptionType);

            Assert.Equal(1, Volatile.Read(ref handlerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));

            var versionAfter = await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-start-only", correlationId);
            Assert.Equal(versionBefore, versionAfter);

            await using var verifyScope = host.Services.CreateAsyncScope();
            var store = verifyScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(StartOnlyE2ESaga)));
            var persisted = await store.Load<W3E2ESagaData>("w3-e2e-start-only", correlationId, CancellationToken.None);
            Assert.NotNull(persisted);
            Assert.Equal("active", persisted.State);
            Assert.Equal(["first"], persisted.Data.AppliedSteps);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Saga_NullTenantBothSides_Accepted()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var endpointName = $"e2e-b3-tenant-{Guid.NewGuid():N}";
        var acceptedCount = 0;
        var nullStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nullUpdated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tenantStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tenantUpdated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deadLetters = new ConcurrentQueue<DeadLetterContext>();
        var dlqCount = 0;
        var expectedDlqReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<W3E2ESagaDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new OuterSuccessSignal(() =>
                {
                    var count = Interlocked.Increment(ref acceptedCount);
                    if (count == 1) nullStarted.TrySetResult();
                    else if (count == 2) nullUpdated.TrySetResult();
                    else if (count == 3) tenantStarted.TrySetResult();
                    else if (count == 4) tenantUpdated.TrySetResult();
                }));
                services.AddSingleton(new TenantSagaSignals(_ => { }));
                services.AddSingleton(new DeadLetterRecorder(ctx =>
                {
                    deadLetters.Enqueue(ctx);
                    if (Interlocked.Increment(ref dlqCount) == 3)
                    {
                        expectedDlqReached.TrySetResult();
                    }
                }));

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddSaga<TenantE2ESaga, W3E2ESagaData>(s =>
                    {
                        s.Name = "w3-e2e-tenant";
                        s.Event<W3TenantStartEvent>(e => e.CorrelationId).StartsSaga();
                        s.Event<W3TenantStepEvent>(e => e.CorrelationId).InStates("active");
                    });
                    m.ConfigureEndpoint<TenantE2ESaga>(e => e.Name = endpointName);
                    m.AddDeadLetterObserver<RecordingTenantDeadLetterObserver>();
                    m.UseConsumeMiddleware<OuterSuccessMiddleware>(ConsumeMiddlewarePosition.Outer);
                });

                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<W3E2ESagaDbContext>(o => o.Consumers.Add(typeof(TenantE2ESaga)));
                services.AddAsterSagaStore<W3E2ESagaDbContext>(o => o.Sagas.Add(typeof(TenantE2ESaga)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

            // 1. Null tenant on both start and follow-up update -> accepted.
            await publisher.Publish(new W3TenantStartEvent("corr-null"));
            await nullStarted.Task.WaitAsync(DefaultTimeout);

            await publisher.Publish(new W3TenantStepEvent("corr-null", "null-step"));
            await nullUpdated.Task.WaitAsync(DefaultTimeout);

            // 2. Null instance tenant vs non-null event tenant -> rejected.
            await publisher.Publish(
                new W3TenantStepEvent("corr-null", "unexpected-tenant"),
                new PublishOptions { TenantId = "tenant-other" });

            // 3. Non-null instance tenant vs null event tenant and mismatched event tenant -> rejected; matching tenant -> accepted.
            await publisher.Publish(
                new W3TenantStartEvent("corr-t-a"),
                new PublishOptions { TenantId = "tenant-a" });
            await tenantStarted.Task.WaitAsync(DefaultTimeout);

            await publisher.Publish(new W3TenantStepEvent("corr-t-a", "missing-tenant"));
            await publisher.Publish(
                new W3TenantStepEvent("corr-t-a", "wrong-tenant"),
                new PublishOptions { TenantId = "tenant-b" });

            await expectedDlqReached.Task.WaitAsync(DefaultTimeout);

            await publisher.Publish(
                new W3TenantStepEvent("corr-t-a", "matching-tenant"),
                new PublishOptions { TenantId = "tenant-a" });
            await tenantUpdated.Task.WaitAsync(DefaultTimeout);

            Assert.Equal(3, deadLetters.Count);
            Assert.All(deadLetters, dlq =>
            {
                Assert.Equal(DeadLetterReason.PermanentFailure, dlq.Reason);
                Assert.Equal(typeof(MessageRejectedException).FullName, dlq.ExceptionType);
            });

            var inspected = await WaitForDeadLettersAsync(
                host.Services.GetRequiredService<IDeadLetterAdmin>(),
                "mem",
                endpointName,
                expectedCount: 3);
            Assert.Equal(3, inspected.Count);
            Assert.All(inspected, i =>
            {
                Assert.Equal("rejected", i.Reason);
                Assert.Equal(typeof(MessageRejectedException).FullName, i.ExceptionType);
            });

            Assert.Equal(4, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));

            await using var verifyScope = host.Services.CreateAsyncScope();
            var store = verifyScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(TenantE2ESaga)));

            var nullInstance = await store.Load<W3E2ESagaData>("w3-e2e-tenant", "corr-null", CancellationToken.None);
            Assert.NotNull(nullInstance);
            Assert.Null(nullInstance.TenantId);
            Assert.Equal(["null-step"], nullInstance.Data.AppliedSteps);

            var tenantInstance = await store.Load<W3E2ESagaData>("w3-e2e-tenant", "corr-t-a", CancellationToken.None);
            Assert.NotNull(tenantInstance);
            Assert.Equal("tenant-a", tenantInstance.TenantId);
            Assert.Equal(["matching-tenant"], tenantInstance.Data.AppliedSteps);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Saga_TenantNotLogged()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var endpointName = $"e2e-b4-priv-{Guid.NewGuid():N}";
        using var logs = new ScopeCapturingLoggerProvider();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var rejectedDlq = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var capturedExceptions = new ConcurrentQueue<Exception>();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(logs);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<W3E2ESagaDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new OuterSuccessSignal(() => started.TrySetResult()));
                services.AddSingleton(new TenantSagaSignals(_ => { }));
                services.AddSingleton(new DeadLetterRecorder(_ => rejectedDlq.TrySetResult()));
                services.AddSingleton(capturedExceptions);

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddSaga<TenantE2ESaga, W3E2ESagaData>(s =>
                    {
                        s.Name = "w3-e2e-privacy";
                        s.Event<W3TenantStartEvent>(e => e.CorrelationId).StartsSaga();
                        s.Event<W3TenantStepEvent>(e => e.CorrelationId).InStates("active");
                    });
                    m.ConfigureEndpoint<TenantE2ESaga>(e => e.Name = endpointName);
                    m.AddDeadLetterObserver<RecordingTenantDeadLetterObserver>();
                    m.UseConsumeMiddleware<ExceptionCapturingMiddleware>(ConsumeMiddlewarePosition.Outer);
                    m.UseConsumeMiddleware<OuterSuccessMiddleware>(ConsumeMiddlewarePosition.Outer);
                });

                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<W3E2ESagaDbContext>(o => o.Consumers.Add(typeof(TenantE2ESaga)));
                services.AddAsterSagaStore<W3E2ESagaDbContext>(o => o.Sagas.Add(typeof(TenantE2ESaga)));
            })
            .Build();

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        var activities = new ConcurrentQueue<Activity>();
        var measurements = new ConcurrentQueue<(string Name, KeyValuePair<string, object?>[] Tags)>();

        using var activityListener = new ActivityListener
        {
            ShouldListenTo = s => ReferenceEquals(s, runtime.Telemetry.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => activities.Enqueue(a),
        };
        ActivitySource.AddActivityListener(activityListener);

        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, runtime.Telemetry.Meter))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, _, tags, _) =>
            measurements.Enqueue((instrument.Name, tags.ToArray())));
        meterListener.SetMeasurementEventCallback<double>((instrument, _, tags, _) =>
            measurements.Enqueue((instrument.Name, tags.ToArray())));
        meterListener.Start();

        IReadOnlyList<DeadLetterMessageInfo> dlqInfo;
        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            var logger = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("w3-e2e-privacy-test");

            using (logger.BeginScope("w3-saga-scope"))
            {
                await publisher.Publish(
                    new W3TenantStartEvent("corr-priv"),
                    new PublishOptions
                    {
                        TenantId = Sentinel,
                        Headers = { ["x-user-header"] = Sentinel },
                    });
                await started.Task.WaitAsync(DefaultTimeout);

                await publisher.Publish(
                    new W3TenantStepEvent("corr-priv", Sentinel),
                    new PublishOptions
                    {
                        TenantId = Sentinel + "-mismatch",
                        Headers = { ["x-user-header"] = Sentinel },
                    });
                await rejectedDlq.Task.WaitAsync(DefaultTimeout);
            }

            // Also verify EfCoreSagaStore.Update direct mismatch exception does not leak Sentinel.
            await using var scope = host.Services.CreateAsyncScope();
            var store = scope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(TenantE2ESaga)));
            var loaded = await store.Load<W3E2ESagaData>("w3-e2e-privacy", "corr-priv", CancellationToken.None);
            Assert.NotNull(loaded);
            var crossTenant = new SagaInstance<W3E2ESagaData>(
                loaded.SagaName,
                loaded.CorrelationId,
                "active",
                loaded.Data,
                null,
                loaded.ConcurrencyToken,
                tenantId: Sentinel + "-direct");
            var storeEx = await Assert.ThrowsAsync<MessageRejectedException>(() =>
                store.Update(crossTenant, CancellationToken.None));
            capturedExceptions.Enqueue(storeEx);

            dlqInfo = await WaitForDeadLettersAsync(
                host.Services.GetRequiredService<IDeadLetterAdmin>(),
                "mem",
                endpointName,
                expectedCount: 1);
        }
        finally
        {
            await host.StopAsync();
        }

        Assert.Contains(logs.Records, r => r.EventId.Id == 3403 && r.Level == LogLevel.Warning);
        Assert.NotEmpty(logs.Texts);
        Assert.NotEmpty(capturedExceptions);
        Assert.NotEmpty(activities);
        Assert.NotEmpty(measurements);
        Assert.Single(dlqInfo);

        Assert.DoesNotContain(logs.Texts, t => t.Contains(Sentinel, StringComparison.Ordinal));
        Assert.DoesNotContain(capturedExceptions, ex =>
            ex.Message.Contains(Sentinel, StringComparison.Ordinal)
            || ex.ToString().Contains(Sentinel, StringComparison.Ordinal));
        var dlqProperties = typeof(DeadLetterMessageInfo).GetProperties();
        Assert.DoesNotContain(dlqProperties, p => string.Equals(p.Name, "Headers", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(dlqProperties, p => string.Equals(p.Name, "Body", StringComparison.OrdinalIgnoreCase));
        Assert.All(dlqInfo, info =>
        {
            Assert.DoesNotContain(Sentinel, info.MessageId, StringComparison.Ordinal);
            Assert.DoesNotContain(Sentinel, info.MessageType, StringComparison.Ordinal);
            Assert.DoesNotContain(Sentinel, info.Reason ?? string.Empty, StringComparison.Ordinal);
            Assert.DoesNotContain(Sentinel, info.ExceptionType ?? string.Empty, StringComparison.Ordinal);
            Assert.DoesNotContain(Sentinel, info.CorrelationId ?? string.Empty, StringComparison.Ordinal);
            foreach (var prop in dlqProperties)
            {
                Assert.DoesNotContain(Sentinel, prop.GetValue(info)?.ToString() ?? string.Empty, StringComparison.Ordinal);
            }
        });
        Assert.DoesNotContain(activities, a =>
            a.DisplayName.Contains(Sentinel, StringComparison.Ordinal)
            || a.TagObjects.Any(t => t.Value?.ToString()?.Contains(Sentinel, StringComparison.Ordinal) == true));
        Assert.DoesNotContain(measurements, m =>
            m.Tags.Any(t => t.Value?.ToString()?.Contains(Sentinel, StringComparison.Ordinal) == true));
    }

    [Fact]
    public async Task EfCoreSagaStore_DetachedUpdate_NullConcurrencyToken_ThrowsSagaConcurrencyException()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<W3E2ESagaDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<W3E2ESagaDbContext>(o => o.Sagas.Add(typeof(ConcurrentOrderSaga)));

        await using var sp = services.BuildServiceProvider();

        await using (var seedScope = sp.CreateAsyncScope())
        {
            var store = seedScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));
            await store.Insert(
                new SagaInstance<W3E2ESagaData>(
                    "w3-e2e-concurrent",
                    "corr-null-token",
                    "active",
                    new W3E2ESagaData { TotalSteps = 1, AppliedSteps = ["initial"] },
                    completedAtUtc: null,
                    concurrencyToken: null,
                    tenantId: Sentinel),
                CancellationToken.None);
        }

        var versionBefore = await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-null-token");
        Assert.NotNull(versionBefore);

        // Detached scope (entity is NOT tracked in this DbContext) attempting Update with ConcurrencyToken == null
        // must fail with SagaConcurrencyException instead of silently performing last-writer-wins.
        await using (var detachedScope = sp.CreateAsyncScope())
        {
            var store = detachedScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));

            var unversioned = new SagaInstance<W3E2ESagaData>(
                "w3-e2e-concurrent",
                "corr-null-token",
                "overwritten",
                new W3E2ESagaData { TotalSteps = 99, AppliedSteps = ["overwritten"] },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: Sentinel);

            var ex = await Assert.ThrowsAsync<SagaConcurrencyException>(() =>
                store.Update(unversioned, CancellationToken.None));
            Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
        }

        var versionAfter = await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-null-token");
        Assert.Equal(versionBefore, versionAfter);

        await using (var verifyScope = sp.CreateAsyncScope())
        {
            var store = verifyScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));
            var loaded = await store.Load<W3E2ESagaData>("w3-e2e-concurrent", "corr-null-token", CancellationToken.None);

            Assert.NotNull(loaded);
            Assert.Equal("active", loaded.State);
            Assert.Equal(1, loaded.Data.TotalSteps);
            Assert.Equal(["initial"], loaded.Data.AppliedSteps);
        }
    }

    [Fact]
    public async Task EfCoreSagaStore_DetachedUpdate_WrongTenantAndNullConcurrencyToken_ThrowsMessageRejectedException()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<W3E2ESagaDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<W3E2ESagaDbContext>(o => o.Sagas.Add(typeof(ConcurrentOrderSaga)));

        await using var sp = services.BuildServiceProvider();

        await using (var seedScope = sp.CreateAsyncScope())
        {
            var store = seedScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));
            await store.Insert(
                new SagaInstance<W3E2ESagaData>(
                    "w3-e2e-concurrent",
                    "corr-tenant-null-token",
                    "active",
                    new W3E2ESagaData { TotalSteps = 1, AppliedSteps = ["initial"] },
                    completedAtUtc: null,
                    concurrencyToken: null,
                    tenantId: Sentinel),
                CancellationToken.None);

            await store.Insert(
                new SagaInstance<W3E2ESagaData>(
                    "w3-e2e-concurrent",
                    "corr-null-tenant-null-token",
                    "active",
                    new W3E2ESagaData { TotalSteps = 1, AppliedSteps = ["initial-null"] },
                    completedAtUtc: null,
                    concurrencyToken: null,
                    tenantId: null),
                CancellationToken.None);
        }

        var versionBeforeTenanted = await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-tenant-null-token");
        var versionBeforeUntenanted = await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-null-tenant-null-token");
        Assert.NotNull(versionBeforeTenanted);
        Assert.NotNull(versionBeforeUntenanted);

        // Detached scope with wrong tenant AND null ConcurrencyToken must throw MessageRejectedException (not retryable SagaConcurrencyException),
        // detach the loaded SagaStateEntity on throw, and allow a subsequent valid Update in the same scope/DbContext.
        byte[]? versionAfterValidUpdate;
        await using (var wrongTenantScope = sp.CreateAsyncScope())
        {
            var store = wrongTenantScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));
            var dbContext = wrongTenantScope.ServiceProvider.GetRequiredService<W3E2ESagaDbContext>();

            var wrongTenant = new SagaInstance<W3E2ESagaData>(
                "w3-e2e-concurrent",
                "corr-tenant-null-token",
                "overwritten",
                new W3E2ESagaData { TotalSteps = 99, AppliedSteps = ["overwritten"] },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: Sentinel + "-wrong");

            var ex = await Assert.ThrowsAsync<MessageRejectedException>(() =>
                store.Update(wrongTenant, CancellationToken.None));
            Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
            Assert.Empty(dbContext.ChangeTracker.Entries<SagaStateEntity>());
            Assert.Equal(versionBeforeTenanted, await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-tenant-null-token"));

            var validUpdate = new SagaInstance<W3E2ESagaData>(
                "w3-e2e-concurrent",
                "corr-tenant-null-token",
                "recovered",
                new W3E2ESagaData { TotalSteps = 2, AppliedSteps = ["initial", "after-detach"] },
                completedAtUtc: null,
                concurrencyToken: versionBeforeTenanted,
                tenantId: Sentinel);

            await store.Update(validUpdate, CancellationToken.None);
            versionAfterValidUpdate = await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-tenant-null-token");
            Assert.NotNull(versionAfterValidUpdate);
            Assert.NotEqual(versionBeforeTenanted, versionAfterValidUpdate);
        }

        await using (var missingTenantScope = sp.CreateAsyncScope())
        {
            var store = missingTenantScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));
            var dbContext = missingTenantScope.ServiceProvider.GetRequiredService<W3E2ESagaDbContext>();

            var missingTenant = new SagaInstance<W3E2ESagaData>(
                "w3-e2e-concurrent",
                "corr-tenant-null-token",
                "overwritten",
                new W3E2ESagaData { TotalSteps = 99, AppliedSteps = ["overwritten"] },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: null);

            var ex = await Assert.ThrowsAsync<MessageRejectedException>(() =>
                store.Update(missingTenant, CancellationToken.None));
            Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
            Assert.Empty(dbContext.ChangeTracker.Entries<SagaStateEntity>());
        }

        await using (var unexpectedTenantScope = sp.CreateAsyncScope())
        {
            var store = unexpectedTenantScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));
            var dbContext = unexpectedTenantScope.ServiceProvider.GetRequiredService<W3E2ESagaDbContext>();

            var unexpectedTenant = new SagaInstance<W3E2ESagaData>(
                "w3-e2e-concurrent",
                "corr-null-tenant-null-token",
                "overwritten",
                new W3E2ESagaData { TotalSteps = 99, AppliedSteps = ["overwritten"] },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: Sentinel);

            var ex = await Assert.ThrowsAsync<MessageRejectedException>(() =>
                store.Update(unexpectedTenant, CancellationToken.None));
            Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
            Assert.Empty(dbContext.ChangeTracker.Entries<SagaStateEntity>());
        }

        Assert.Equal(versionAfterValidUpdate, await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-tenant-null-token"));
        Assert.Equal(versionBeforeUntenanted, await QuerySagaVersionAsync(db.ConnectionString, "w3-e2e-concurrent", "corr-null-tenant-null-token"));

        await using (var verifyScope = sp.CreateAsyncScope())
        {
            var store = verifyScope.ServiceProvider.GetServices<ISagaStore>()
                .Single(s => s.CanStore(typeof(ConcurrentOrderSaga)));

            var tenanted = await store.Load<W3E2ESagaData>("w3-e2e-concurrent", "corr-tenant-null-token", CancellationToken.None);
            Assert.NotNull(tenanted);
            Assert.Equal("recovered", tenanted.State);
            Assert.Equal(Sentinel, tenanted.TenantId);
            Assert.Equal(2, tenanted.Data.TotalSteps);
            Assert.Equal(["initial", "after-detach"], tenanted.Data.AppliedSteps);

            var untenanted = await store.Load<W3E2ESagaData>("w3-e2e-concurrent", "corr-null-tenant-null-token", CancellationToken.None);
            Assert.NotNull(untenanted);
            Assert.Equal("active", untenanted.State);
            Assert.Null(untenanted.TenantId);
            Assert.Equal(["initial-null"], untenanted.Data.AppliedSteps);
        }
    }

    private static async Task<IReadOnlyList<DeadLetterMessageInfo>> WaitForDeadLettersAsync(
        IDeadLetterAdmin admin,
        string transportName,
        string endpointName,
        int expectedCount)
    {
        var deadline = DateTime.UtcNow + DefaultTimeout;
        while (true)
        {
            var items = await admin.Inspect(transportName, endpointName, Math.Max(10, expectedCount));
            if (items.Count >= expectedCount)
            {
                return items;
            }

            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException(
                    $"Expected {expectedCount} dead-letter entry/entries on '{transportName}/{endpointName}', observed {items.Count}.");
            }

            await Task.Delay(10);
        }
    }

    private static async Task<long> ReadCommittedOffsetAsync(string bootstrapServers, string groupId, string topic, int partition)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrapServers }).Build();
        var results = await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(groupId, [new TopicPartition(topic, partition)])],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });

        var entry = Assert.Single(Assert.Single(results).Partitions);
        return entry.Offset.Value;
    }

    private static async Task<byte[]?> QuerySagaVersionAsync(string connectionString, string sagaName, string correlationId)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT [Version]
            FROM [messaging].[SagaStates]
            WHERE [SagaName] = @sagaName AND [CorrelationId] = @correlationId;
            """;
        cmd.Parameters.Add("@sagaName", SqlDbType.NVarChar, 200).Value = sagaName;
        cmd.Parameters.Add("@correlationId", SqlDbType.NVarChar, 128).Value = correlationId;
        var result = await cmd.ExecuteScalarAsync();
        return result is byte[] bytes ? bytes : null;
    }

    [AsterMessage("w3.e2e.saga-start", 1)]
    public sealed record W3SagaStartEvent(string CorrelationId);

    [AsterMessage("w3.e2e.saga-step", 1)]
    public sealed record W3SagaStepEvent(string CorrelationId, string StepName);

    [AsterMessage("w3.e2e.start-only", 1)]
    public sealed record W3StartOnlyEvent(string CorrelationId, string StepName);

    [AsterMessage("w3.e2e.tenant-start", 1)]
    public sealed record W3TenantStartEvent(string CorrelationId);

    [AsterMessage("w3.e2e.tenant-step", 1)]
    public sealed record W3TenantStepEvent(string CorrelationId, string StepName);

    public sealed class W3E2ESagaData
    {
        public int TotalSteps { get; set; }

        public List<string> AppliedSteps { get; set; } = [];
    }

    private sealed class W3E2ESagaDbContext(DbContextOptions<W3E2ESagaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
            modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
            modelBuilder.ConfigureAsterSagaEntities(excludeFromMigrations: true);
        }
    }

    private sealed record KafkaCrashControl(TaskCompletionSource AfterCommitReadyToCrash)
    {
        public bool ShouldCrash { get; set; } = true;
    }

    private sealed record KafkaInventoryCounter(Action OnRun);

    private sealed record OuterSuccessSignal(Action OnSuccess);

    private sealed record ResponderCounter(Action OnCall);

    private sealed record DeadLetterCounter(Action OnDeadLetter);

    private sealed record DeadLetterRecorder(Action<DeadLetterContext> OnDeadLetter);

    private sealed record SagaStepObserver(Action OnStarted, Action OnStepCompleted);

    private sealed record StartOnlySagaState(Action OnRun);

    private sealed record TenantSagaSignals(Action<string> OnAccepted);

    private sealed class E2EKafkaInventoryConsumer(InventoryDbContext db, KafkaInventoryCounter counter) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            counter.OnRun();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });
            return Task.CompletedTask;
        }
    }

    private sealed class CrashBeforeKafkaOffsetCommitMiddleware(KafkaCrashControl control) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next();

            if (control.ShouldCrash)
            {
                control.AfterCommitReadyToCrash.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, context.ConsumeContext.CancellationToken);
                }
                catch (OperationCanceledException)
                {
                }

                throw new SimulatedCrashException("Simulated crash after SQL inbox commit before Kafka offset commit.");
            }
        }
    }

    private sealed class OuterSuccessMiddleware(OuterSuccessSignal signal) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next();
            signal.OnSuccess();
        }
    }

    private sealed class SqlInboxResponderConsumer(InventoryDbContext db, ResponderCounter counter) : IConsumer<OrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            counter.OnCall();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });

            await context.Respond(
                new StockReservedEvent(context.Message.OrderId, $"attempt-{context.ConsumeContextAttempt()}"),
                context.CancellationToken);
        }
    }

    private sealed class ConcurrentOrderSaga :
        ISagaHandler<W3E2ESagaData, W3SagaStartEvent>,
        ISagaHandler<W3E2ESagaData, W3SagaStepEvent>
    {
        public Task Handle(SagaContext<W3E2ESagaData, W3SagaStartEvent> context)
        {
            context.TransitionTo("active");
            return Task.CompletedTask;
        }

        public Task Handle(SagaContext<W3E2ESagaData, W3SagaStepEvent> context)
        {
            context.Data.TotalSteps++;
            context.Data.AppliedSteps.Add(context.ConsumeContext.Message.StepName);
            return Task.CompletedTask;
        }
    }

    private sealed class SagaStepCompletionMiddleware(SagaStepObserver observer) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next();
            if (context.ConsumeContext is ConsumeContext<W3SagaStartEvent>)
            {
                observer.OnStarted();
            }
            else if (context.ConsumeContext is ConsumeContext<W3SagaStepEvent>)
            {
                observer.OnStepCompleted();
            }
        }
    }

    private sealed class CountingDeadLetterObserver(DeadLetterCounter counter) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            counter.OnDeadLetter();
            return Task.CompletedTask;
        }
    }

    private sealed class StartOnlyE2ESaga(StartOnlySagaState state) : ISagaHandler<W3E2ESagaData, W3StartOnlyEvent>
    {
        public Task Handle(SagaContext<W3E2ESagaData, W3StartOnlyEvent> context)
        {
            state.OnRun();
            context.Data.TotalSteps++;
            context.Data.AppliedSteps.Add(context.ConsumeContext.Message.StepName);
            context.TransitionTo("active");
            return Task.CompletedTask;
        }
    }

    private sealed class CapturingDeadLetterObserver(TaskCompletionSource<DeadLetterContext> tcs) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            tcs.TrySetResult(context);
            return Task.CompletedTask;
        }
    }

    private sealed class TenantE2ESaga(TenantSagaSignals signals) :
        ISagaHandler<W3E2ESagaData, W3TenantStartEvent>,
        ISagaHandler<W3E2ESagaData, W3TenantStepEvent>
    {
        public Task Handle(SagaContext<W3E2ESagaData, W3TenantStartEvent> context)
        {
            context.TransitionTo("active");
            signals.OnAccepted(context.CorrelationId);
            return Task.CompletedTask;
        }

        public Task Handle(SagaContext<W3E2ESagaData, W3TenantStepEvent> context)
        {
            context.Data.TotalSteps++;
            context.Data.AppliedSteps.Add(context.ConsumeContext.Message.StepName);
            signals.OnAccepted(context.CorrelationId);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingTenantDeadLetterObserver(DeadLetterRecorder recorder) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            recorder.OnDeadLetter(context);
            return Task.CompletedTask;
        }
    }

    private sealed class ExceptionCapturingMiddleware(ConcurrentQueue<Exception> exceptions) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            try
            {
                await next();
            }
            catch (Exception ex)
            {
                exceptions.Enqueue(ex);
                throw;
            }
        }
    }

    private sealed class ScopeCapturingLoggerProvider : ILoggerProvider, ISupportExternalScope
    {
        private IExternalScopeProvider? _scopes;

        public ConcurrentQueue<string> Texts { get; } = new();

        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Records { get; } = new();

        public void SetScopeProvider(IExternalScopeProvider scopeProvider) => _scopes = scopeProvider;

        public ILogger CreateLogger(string categoryName) => new Logger(this);

        public void Dispose()
        {
        }

        private sealed class Logger(ScopeCapturingLoggerProvider owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => owner._scopes?.Push(state);

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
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

                owner._scopes?.ForEachScope((s, t) =>
                {
                    t.Enqueue(s?.ToString() ?? string.Empty);
                    if (s is IEnumerable<KeyValuePair<string, object?>> scopeStructured)
                    {
                        foreach (var kvp in scopeStructured)
                        {
                            t.Enqueue(kvp.Key + "=" + kvp.Value);
                        }
                    }
                }, owner.Texts);
                owner.Records.Enqueue((logLevel, eventId, msg));
            }
        }
    }
}

internal static class ConsumeContextTestExtensions
{
    public static int ConsumeContextAttempt(this ConsumeContext context) => context.Delivery.Attempt;
}
