using System.Collections.Concurrent;
using System.Data;
using System.Net;
using System.Net.Sockets;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class OutboxDispatcherTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public void ComputeRetryDelay_Formula()
    {
        var options = new OutboxDispatcherOptions
        {
            InitialRetryDelay = TimeSpan.FromSeconds(1),
            MaxRetryDelay = TimeSpan.FromMinutes(5),
            JitterFactor = 0.2,
        };

        // Zero-offset midpoint (jitterSample = 0.5) => exact exponential backoff capped at MaxRetryDelay.
        Assert.Equal(TimeSpan.FromSeconds(1), OutboxDispatcher.ComputeRetryDelay(1, options, 0.5));
        Assert.Equal(TimeSpan.FromSeconds(2), OutboxDispatcher.ComputeRetryDelay(2, options, 0.5));
        Assert.Equal(TimeSpan.FromSeconds(4), OutboxDispatcher.ComputeRetryDelay(3, options, 0.5));
        Assert.Equal(TimeSpan.FromSeconds(8), OutboxDispatcher.ComputeRetryDelay(4, options, 0.5));
        Assert.Equal(TimeSpan.FromMinutes(5), OutboxDispatcher.ComputeRetryDelay(10, options, 0.5));
        Assert.Equal(TimeSpan.FromMinutes(5), OutboxDispatcher.ComputeRetryDelay(1000, options, 0.5));

        // Symmetric ±JitterFactor bounds at jitterSample 0.0 and 1.0.
        Assert.Equal(TimeSpan.FromMilliseconds(800), OutboxDispatcher.ComputeRetryDelay(1, options, 0.0));
        Assert.Equal(TimeSpan.FromMilliseconds(1200), OutboxDispatcher.ComputeRetryDelay(1, options, 1.0));
        Assert.Equal(TimeSpan.FromSeconds(240), OutboxDispatcher.ComputeRetryDelay(20, options, 0.0));
        Assert.Equal(TimeSpan.FromSeconds(360), OutboxDispatcher.ComputeRetryDelay(20, options, 1.0));
    }

    [Fact]
    public async Task Dispatcher_InvalidPublishTimeoutVsLeaseDuration_FailsAtStart()
    {
        var store = new FakeOutboxStore();
        var pub = new FakeEnvelopePublisher((_, _, _) => Task.FromResult(new TransportPublishResult(true, true)));
        var dispatcher = CreateDispatcher(
            store,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(20),
                PublishTimeout = TimeSpan.FromSeconds(10), // 10 * 2 == 20, NOT strictly less than 20
            });

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => dispatcher.StartAsync(CancellationToken.None));
    }

    [Fact]
    public async Task Dispatcher_CrashAfterConfirmBeforeMark_DuplicateNotLoss()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var deliveryId = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-crash-after-confirm");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var deliveredIds = new ConcurrentQueue<string>();
        var pub = new FakeEnvelopePublisher((_, env, _) =>
        {
            deliveredIds.Enqueue(env.MessageId);
            return Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: true));
        });

        var dispatcher = CreateDispatcher(store, pub, new FakeBusState(isStarted: true), new OutboxDispatcherOptions());
        dispatcher.BeforeMarkPublished = (_, _) => throw new InvalidOperationException("Simulated process crash after confirm before MarkPublished");

        // First run: confirms at transport, then crashes before MarkPublished.
        await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.RunOnceAsync(CancellationToken.None));
        Assert.Single(deliveredIds);

        var statusAfterCrash = await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';");
        Assert.Equal((byte)OutboxDeliveryStatus.Leased, statusAfterCrash);

        // Lease expires (no Sleep); restarted dispatcher reclaims, publishes again (duplicate), and marks Published.
        await db.ExpireLeaseAsync(deliveryId);
        dispatcher.BeforeMarkPublished = null;

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, processed);
        Assert.Equal(2, deliveredIds.Count);

        var finalStatus = await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';");
        Assert.Equal((byte)OutboxDeliveryStatus.Published, finalStatus);
    }

    [Fact]
    public async Task Dispatcher_NotConfirmed_Reschedules()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var deliveryId = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-unconfirmed");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var pub = new FakeEnvelopePublisher((_, _, _) =>
            Task.FromResult(new TransportPublishResult(Confirmed: false, Routed: true, Reason: "nack")));

        var dispatcher = CreateDispatcher(
            store,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions { MaxAttempts = 5, InitialRetryDelay = TimeSpan.FromSeconds(10), JitterFactor = 0 });

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, processed);

        var (status, attempts, lastError, isFuture) = await ReadDeliveryStateAsync(db.ConnectionString, deliveryId);
        Assert.Equal(OutboxDeliveryStatus.Pending, status);
        Assert.Equal(1, attempts);
        Assert.Equal("TransportPublishResult:NotConfirmed", lastError);
        Assert.True(isFuture);
    }

    [Fact]
    public async Task Dispatcher_PublishFails_ReschedulesWithBackoff()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var deliveryId = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-publish-fail", payload: """{"secret":"SUPER_SECRET_PAYLOAD"}""");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var pub = new FakeEnvelopePublisher((_, _, _) =>
            Task.FromException<TransportPublishResult>(new UnroutableMessageException("contains SUPER_SECRET_PAYLOAD")));

        var dispatcher = CreateDispatcher(
            store,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions { MaxAttempts = 5, InitialRetryDelay = TimeSpan.FromSeconds(30), JitterFactor = 0 });

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, processed);

        var (status, attempts, lastError, isFuture) = await ReadDeliveryStateAsync(db.ConnectionString, deliveryId);
        Assert.Equal(OutboxDeliveryStatus.Pending, status);
        Assert.Equal(1, attempts);
        Assert.Equal(typeof(UnroutableMessageException).FullName, lastError);
        Assert.DoesNotContain("SUPER_SECRET_PAYLOAD", lastError!, StringComparison.Ordinal);
        Assert.True(isFuture);
    }

    [Fact]
    public async Task Dispatcher_MaxAttempts_DeadLetters()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var deliveryId = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-max-attempts");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var pub = new FakeEnvelopePublisher((_, _, _) =>
            Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: false)));

        var dispatcher = CreateDispatcher(
            store,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions { MaxAttempts = 3, InitialRetryDelay = TimeSpan.FromSeconds(1), JitterFactor = 0 });

        for (var i = 1; i <= 2; i++)
        {
            Assert.Equal(1, await dispatcher.RunOnceAsync(CancellationToken.None));
            var (st, att, _, _) = await ReadDeliveryStateAsync(db.ConnectionString, deliveryId);
            Assert.Equal(OutboxDeliveryStatus.Pending, st);
            Assert.Equal(i, att);
            await db.MakeDueNowAsync(deliveryId);
        }

        // 3rd attempt hits MaxAttempts => DeadLettered.
        Assert.Equal(1, await dispatcher.RunOnceAsync(CancellationToken.None));
        var (finalStatus, finalAttempts, finalError, _) = await ReadDeliveryStateAsync(db.ConnectionString, deliveryId);
        Assert.Equal(OutboxDeliveryStatus.DeadLettered, finalStatus);
        Assert.Equal(3, finalAttempts);
        Assert.Equal("TransportPublishResult:Unroutable", finalError);
    }

    [Fact]
    public async Task Dispatcher_ClaimedAttemptAboveMax_DeadLettersWithoutPublish()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var deliveryId = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-poison", initialAttemptCount: 5);
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var publishCalls = 0;
        var pub = new FakeEnvelopePublisher((_, _, _) =>
        {
            Interlocked.Increment(ref publishCalls);
            return Task.FromResult(new TransportPublishResult(true, true));
        });

        // Claim increments AttemptCount from 5 -> 6, which exceeds MaxAttempts = 5 => dead-letter without calling transport!
        var dispatcher = CreateDispatcher(store, pub, new FakeBusState(isStarted: true), new OutboxDispatcherOptions { MaxAttempts = 5 });
        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(1, processed);
        Assert.Equal(0, publishCalls);

        var (status, attempts, error, _) = await ReadDeliveryStateAsync(db.ConnectionString, deliveryId);
        Assert.Equal(OutboxDeliveryStatus.DeadLettered, status);
        Assert.Equal(6, attempts);
        Assert.Equal("max-attempts-exceeded", error);
    }

    [Fact]
    public async Task Dispatcher_TransportUnavailable_ReleasesWithoutAttemptPenalty()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var id1 = await InsertDeliveryAsync(db.ConnectionString, "rabbit", "msg-unavail-1");
        var id2 = await InsertDeliveryAsync(db.ConnectionString, "rabbit", "msg-unavail-2");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        // Exercise the real RabbitMqTransport adapter in Background connect mode against an unreachable port
        // so the real exception thrown by RabbitMqTransport flows through ITransportEnvelopePublisher -> OutboxDispatcher.
        var unusedPort = ReserveUnusedTcpPort();
        var unreachableUri = $"amqp://guest:guest@127.0.0.1:{unusedPort}/";

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<RabbitMqTransport>("rabbit", t =>
                    {
                        t.ConnectionString(unreachableUri);
                        t.StartupConnectMode = StartupConnectMode.Background;
                        t.InitialConnectRetryDelay = TimeSpan.FromSeconds(30);
                        t.PublisherConfirms = true;
                    });
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var envPublisher = host.Services.GetRequiredService<ITransportEnvelopePublisher>();
            var topology = host.Services.GetRequiredService<IMessagingTopology>();
            var busState = host.Services.GetRequiredService<IMessageBusState>();

            var dispatcher = new OutboxDispatcher(
                store,
                envPublisher,
                topology,
                busState,
                Options.Create(new OutboxDispatcherOptions { MaxAttempts = 2 }));

            for (var run = 0; run < 3; run++)
            {
                var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
                Assert.Equal(0, processed);
                Assert.True(dispatcher.LastRunHitTransportUnavailable);
            }

            foreach (var id in new[] { id1, id2 })
            {
                var (status, attempts, _, _) = await ReadDeliveryStateAsync(db.ConnectionString, id);
                Assert.Equal(OutboxDeliveryStatus.Pending, status);
                Assert.Equal(0, attempts);
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Dispatcher_InvalidEnvelope_DeadLettersImmediately()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var idCorruptJson = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-bad-headers", headersJson: "{not-valid-json");
        var idBadDest = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-bad-dest", destination: "unknown-prefix:foo");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var publishCalls = 0;
        var pub = new FakeEnvelopePublisher((_, _, _) =>
        {
            Interlocked.Increment(ref publishCalls);
            return Task.FromResult(new TransportPublishResult(true, true));
        });

        var dispatcher = CreateDispatcher(store, pub, new FakeBusState(isStarted: true), new OutboxDispatcherOptions { MaxAttempts = 10 });
        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(2, processed);
        Assert.Equal(0, publishCalls);

        var (st1, att1, err1, _) = await ReadDeliveryStateAsync(db.ConnectionString, idCorruptJson);
        Assert.Equal(OutboxDeliveryStatus.DeadLettered, st1);
        Assert.Equal(1, att1);
        Assert.Equal("invalid-envelope", err1);

        var (st2, att2, err2, _) = await ReadDeliveryStateAsync(db.ConnectionString, idBadDest);
        Assert.Equal(OutboxDeliveryStatus.DeadLettered, st2);
        Assert.Equal(1, att2);
        Assert.Equal("invalid-envelope", err2);
    }

    [Fact]
    public async Task Dispatcher_LeaseBudgetExhausted_ReleasesRemainder()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var id1 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-budget-1");
        var id2 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-budget-2");
        var id3 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-budget-3");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var fakeTime = new FakeTimeProvider();

        var publishedCount = 0;
        var pub = new FakeEnvelopePublisher((_, _, _) =>
        {
            Interlocked.Increment(ref publishedCount);
            // Advance fake clock past LeaseDuration - PublishTimeout - 2s (= 30 - 10 - 2 = 18s) during first publish.
            fakeTime.Advance(TimeSpan.FromSeconds(19));
            return Task.FromResult(new TransportPublishResult(true, true));
        });

        var dispatcher = CreateDispatcher(
            store,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(10),
            },
            timeProvider: fakeTime);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(1, processed);
        Assert.Equal(1, publishedCount);

        var states = new[]
        {
            await ReadDeliveryStateAsync(db.ConnectionString, id1),
            await ReadDeliveryStateAsync(db.ConnectionString, id2),
            await ReadDeliveryStateAsync(db.ConnectionString, id3),
        };

        Assert.Equal(1, states.Count(s => s.Status == OutboxDeliveryStatus.Published));
        Assert.Equal(2, states.Count(s => s.Status == OutboxDeliveryStatus.Pending && s.AttemptCount == 0));
    }

    [Fact]
    public async Task Dispatcher_ShutdownMidBatch_ReleasesLeases()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var id1 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-shut-1");
        var id2 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-shut-2");
        var id3 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-shut-3");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        using var cts = new CancellationTokenSource();

        var pub = new FakeEnvelopePublisher((_, _, _) =>
        {
            // Trigger shutdown immediately after confirming the first delivery.
            cts.Cancel();
            return Task.FromResult(new TransportPublishResult(true, true));
        });

        var dispatcher = CreateDispatcher(store, pub, new FakeBusState(isStarted: true), new OutboxDispatcherOptions { BatchSize = 10 });
        var processed = await dispatcher.RunOnceAsync(cts.Token);

        Assert.Equal(1, processed);

        var states = new[]
        {
            await ReadDeliveryStateAsync(db.ConnectionString, id1),
            await ReadDeliveryStateAsync(db.ConnectionString, id2),
            await ReadDeliveryStateAsync(db.ConnectionString, id3),
        };

        Assert.Equal(1, states.Count(s => s.Status == OutboxDeliveryStatus.Published));
        Assert.Equal(2, states.Count(s => s.Status == OutboxDeliveryStatus.Pending && s.AttemptCount == 0));
    }

    [Fact]
    public async Task Dispatcher_StoreDown_LogsAndBacksOff_DoesNotCrashHost()
    {
        var firstFailure = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondAttempt = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var claimCalls = 0;

        var failingStore = new FakeOutboxStore
        {
            OnClaim = _ =>
            {
                var n = Interlocked.Increment(ref claimCalls);
                if (n == 1)
                {
                    firstFailure.TrySetResult();
                }
                else if (n >= 2)
                {
                    secondAttempt.TrySetResult();
                }

                throw new IOException("Simulated store outage");
            },
        };

        var fakeTime = new FakeTimeProvider();
        var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(logCapture));

        var dispatcher = CreateDispatcher(
            failingStore,
            new FakeEnvelopePublisher((_, _, _) => Task.FromResult(new TransportPublishResult(true, true))),
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions(),
            loggerFactory.CreateLogger<OutboxDispatcher>(),
            fakeTime);

        await dispatcher.StartAsync(CancellationToken.None);
        try
        {
            await firstFailure.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // Wait until ExecuteAsync has logged the error (right before entering DelaySafeAsync).
            var logDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (logCapture.Messages.Count == 0 && DateTime.UtcNow < logDeadline)
            {
                await Task.Yield();
            }

            Assert.Equal(1, Volatile.Read(ref claimCalls));

            // Advance fake clock past 1s initial store backoff -> retries without crashing host.
            // Pump small increments until ExecuteAsync's timer callback fires deterministically.
            var retryDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (!secondAttempt.Task.IsCompleted && DateTime.UtcNow < retryDeadline)
            {
                fakeTime.Advance(TimeSpan.FromMilliseconds(250));
                await Task.Yield();
            }

            await secondAttempt.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(Volatile.Read(ref claimCalls) >= 2);
            Assert.Contains(logCapture.Messages, m => m.Contains("IOException", StringComparison.Ordinal));
        }
        finally
        {
            await dispatcher.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Dispatcher_PublishHangs_TimesOutBeforeLease()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var deliveryId = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-hang");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var fakeTime = new FakeTimeProvider();

        var publishEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pub = new FakeEnvelopePublisher(async (_, _, ct) =>
        {
            publishEntered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            return new TransportPublishResult(true, true);
        });

        var dispatcher = CreateDispatcher(
            store,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions
            {
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
            },
            timeProvider: fakeTime);

        var runTask = dispatcher.RunOnceAsync(CancellationToken.None);
        await publishEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Advance fake time by PublishTimeout (5s, well before 30s lease).
        fakeTime.Advance(TimeSpan.FromSeconds(5));

        var processed = await runTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, processed);

        // Timed-out delivery lease is released without attempt penalty.
        var (status, attempts, _, _) = await ReadDeliveryStateAsync(db.ConnectionString, deliveryId);
        Assert.Equal(OutboxDeliveryStatus.Pending, status);
        Assert.Equal(0, attempts);
    }

    [Fact]
    public async Task Dispatcher_WaitsForBusStarted()
    {
        var busState = new FakeBusState(isStarted: false);
        var claimedAfterStart = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var claimCalls = 0;

        var store = new FakeOutboxStore
        {
            OnClaim = _ =>
            {
                Interlocked.Increment(ref claimCalls);
                claimedAfterStart.TrySetResult();
                return Array.Empty<ClaimedOutboxDelivery>();
            },
        };

        var fakeTime = new FakeTimeProvider();
        var dispatcher = CreateDispatcher(
            store,
            new FakeEnvelopePublisher((_, _, _) => Task.FromResult(new TransportPublishResult(true, true))),
            busState,
            new OutboxDispatcherOptions(),
            timeProvider: fakeTime);

        await dispatcher.StartAsync(CancellationToken.None);
        try
        {
            // Yield a few times while bus is NOT started -> must never claim.
            await Task.Yield();
            Assert.Equal(0, Volatile.Read(ref claimCalls));

            // Now signal bus started -> dispatcher wakes up and claims immediately.
            busState.SetStarted();
            await claimedAfterStart.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(Volatile.Read(ref claimCalls) >= 1);
        }
        finally
        {
            await dispatcher.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Dispatcher_TransportWithoutConfirms_FailsAtStart()
    {
        // Case 1: Real host with a fake transport advertising PublisherConfirms = false.
        var claimCalls = 0;
        var fakeStore = new FakeOutboxStore
        {
            OnClaim = _ =>
            {
                Interlocked.Increment(ref claimCalls);
                return Array.Empty<ClaimedOutboxDelivery>();
            },
        };
        using var logCapture = new CapturingLoggerProvider();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(logCapture);
            })
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<NoConfirmFakeTransport>("noconfirm");
                });
                services.AddSingleton<IOutboxStore>(fakeStore);
                services.AddAsterOutboxDispatcher(o => o.PollInterval = TimeSpan.FromMilliseconds(50));
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
        Assert.Equal(0, Volatile.Read(ref claimCalls));
        Assert.Contains(logCapture.Entries, e => e.Level == LogLevel.Critical && e.Message.Contains("noconfirm", StringComparison.Ordinal));

        // Case 2: Async startup order where dispatcher waits on WhenStarted before bus starts.
        var asyncClaimCalls = 0;
        var asyncStore = new FakeOutboxStore
        {
            OnClaim = _ =>
            {
                Interlocked.Increment(ref asyncClaimCalls);
                return Array.Empty<ClaimedOutboxDelivery>();
            },
        };
        var asyncBusState = new FakeBusState(isStarted: false, publisherConfirms: false);
        using var asyncLogCapture = new CapturingLoggerProvider();
        using var asyncLoggerFactory = LoggerFactory.Create(b => b.AddProvider(asyncLogCapture));
        var dispatcher = CreateDispatcher(
            asyncStore,
            new FakeEnvelopePublisher((_, _, _) => Task.FromResult(new TransportPublishResult(true, true))),
            asyncBusState,
            new OutboxDispatcherOptions(),
            asyncLoggerFactory.CreateLogger<OutboxDispatcher>());

        await dispatcher.StartAsync(CancellationToken.None);
        try
        {
            asyncBusState.SetStarted();
            Assert.NotNull(dispatcher.ExecuteTask);
            await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
                dispatcher.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(0, Volatile.Read(ref asyncClaimCalls));
            Assert.Contains(asyncLogCapture.Entries, e => e.Level == LogLevel.Critical);
        }
        finally
        {
            await dispatcher.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Dispatcher_StoppingCancelledDuringReschedule_CompletesRescheduleAndReleasesRemainingWithoutAttemptPenalty()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var id1 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-resched-cancel-1");
        var id2 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-resched-cancel-2");
        var id3 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-resched-cancel-3");

        var realStore = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        using var stoppingCts = new CancellationTokenSource();
        var rescheduleTokenWasCancelled = true;
        var rescheduleCalled = false;

        var interceptingStore = new InterceptingOutboxStore(
            realStore,
            onBeforeReschedule: ct =>
            {
                rescheduleCalled = true;
                stoppingCts.Cancel();
                rescheduleTokenWasCancelled = ct.IsCancellationRequested;
            });

        var pub = new FakeEnvelopePublisher((_, _, _) =>
            Task.FromResult(new TransportPublishResult(Confirmed: false, Routed: true, Reason: "nack")));

        var dispatcher = CreateDispatcher(
            interceptingStore,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions { BatchSize = 10, MaxAttempts = 5, InitialRetryDelay = TimeSpan.FromSeconds(10), JitterFactor = 0 });

        var processed = await dispatcher.RunOnceAsync(stoppingCts.Token);

        Assert.True(rescheduleCalled);
        Assert.False(rescheduleTokenWasCancelled);
        Assert.Equal(1, processed);

        // First item completed Reschedule (AttemptCount = 1, NextAttemptInFuture = true).
        var first = await ReadDeliveryStateAsync(db.ConnectionString, id1);
        Assert.Equal(OutboxDeliveryStatus.Pending, first.Status);
        Assert.Equal(1, first.AttemptCount);
        Assert.True(first.NextAttemptInFuture);

        // Remaining items were released without attempt penalty.
        foreach (var remainingId in new[] { id2, id3 })
        {
            var state = await ReadDeliveryStateAsync(db.ConnectionString, remainingId);
            Assert.Equal(OutboxDeliveryStatus.Pending, state.Status);
            Assert.Equal(0, state.AttemptCount);
        }
    }

    [Fact]
    public async Task Dispatcher_ErrorClassification_ByExceptionTypeOnly()
    {
        // Pure type-based classification checks.
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new TransportUnavailableException("down")));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new InvalidOperationException("bus stopping")));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new TimeoutException("timed out")));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new IOException("pipe broken")));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new SocketException()));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new MessagingException("wrapped", new TimeoutException())));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new MessagingException("wrapped", new IOException())));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new MessagingException("wrapped", new SocketException())));
        Assert.True(OutboxDispatcher.IsTransportUnavailable(new MessagingException("wrapped", new TransportUnavailableException())));

        // Real RabbitMqTransport adapter throws TransportUnavailableException when disconnected (classified as unavailable).
        var unusedPort = ReserveUnusedTcpPort();
        await using (var realRabbit = new RabbitMqTransport()
            .ConnectionString($"amqp://guest:guest@127.0.0.1:{unusedPort}/"))
        {
            realRabbit.StartupConnectMode = StartupConnectMode.Background;
            realRabbit.InitialConnectRetryDelay = TimeSpan.FromSeconds(30);
            await realRabbit.Start("rabbit");
            try
            {
                var sampleEnvelope = new MessageEnvelope(
                    MessageId: "msg-real-rabbit-unavail",
                    MessageType: "orders.order-created",
                    SchemaVersion: 1,
                    ContentType: "application/json",
                    CreatedAtUtc: DateTimeOffset.UtcNow,
                    CorrelationId: null,
                    CausationId: null,
                    TraceParent: null,
                    TenantId: null,
                    PartitionKey: null,
                    Headers: new Dictionary<string, string>(StringComparer.Ordinal),
                    Body: "{}"u8.ToArray());

                var realPublishEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                    realRabbit.Publisher.Publish(sampleEnvelope));
                Assert.True(OutboxDispatcher.IsTransportUnavailable(realPublishEx));

                var realSendEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                    realRabbit.Publisher.Send(sampleEnvelope, "orders-ep"));
                Assert.True(OutboxDispatcher.IsTransportUnavailable(realSendEx));
            }
            finally
            {
                await realRabbit.Stop();
            }
        }

        // String-matching is removed: plain MessagingException (message-level failure) is NOT unavailable regardless of text.
        Assert.False(OutboxDispatcher.IsTransportUnavailable(new MessagingException("connection is closed / unavailable / is faulted / stopping")));
        Assert.False(OutboxDispatcher.IsTransportUnavailable(new UnroutableMessageException("unroutable", new IOException())));
        Assert.False(OutboxDispatcher.IsTransportUnavailable(new MessageRejectedException("rejected", new IOException())));
        Assert.False(OutboxDispatcher.IsTransportUnavailable(new ArgumentException("unavailable")));

        // Verify behavioral difference in RunOnceAsync: plain MessagingException reschedules (AttemptCount = 1).
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var idPlain = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-plain-msgex");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var pub = new FakeEnvelopePublisher((_, _, _) =>
            Task.FromException<TransportPublishResult>(new MessagingException("transport is unavailable and not currently connected")));

        var dispatcher = CreateDispatcher(
            store,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions { MaxAttempts = 5, InitialRetryDelay = TimeSpan.FromSeconds(10), JitterFactor = 0 });

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, processed);

        var (status, attempts, lastError, isFuture) = await ReadDeliveryStateAsync(db.ConnectionString, idPlain);
        Assert.Equal(OutboxDeliveryStatus.Pending, status);
        Assert.Equal(1, attempts);
        Assert.Equal(typeof(MessagingException).FullName, lastError);
        Assert.True(isFuture);
    }

    [Fact]
    public async Task Dispatcher_MarkPublishedThrows_LeavesRowLeasedAndDoesNotReschedule()
    {
        var deliveryId = Guid.NewGuid();
        var leaseToken = Guid.NewGuid();
        var status = OutboxDeliveryStatus.Leased;
        var markCalls = 0;
        var rescheduleCalls = 0;
        var deadLetterCalls = 0;
        var releaseCalls = 0;

        var fakeStore = new FakeOutboxStore
        {
            OnClaim = _ =>
            [
                new ClaimedOutboxDelivery(
                    deliveryId,
                    leaseToken,
                    AttemptCount: 1,
                    TransportName: "mem",
                    Destination: "publish:orders.order-created/v1",
                    RoutingKey: null,
                    Envelope: new MessageEnvelope(
                        MessageId: "msg-mark-fail",
                        MessageType: "orders.order-created",
                        SchemaVersion: 1,
                        ContentType: "application/json",
                        CreatedAtUtc: DateTimeOffset.UtcNow,
                        CorrelationId: null,
                        CausationId: null,
                        TraceParent: null,
                        TenantId: null,
                        PartitionKey: null,
                        Headers: new Dictionary<string, string>(StringComparer.Ordinal),
                        Body: "{}"u8.ToArray())),
            ],
            OnMarkPublished = (_, _, ct) =>
            {
                Interlocked.Increment(ref markCalls);
                Assert.True(ct.CanBeCanceled);
                throw new IOException("Simulated transient SQL failure during MarkPublished");
            },
            OnReschedule = (_, _, _, _, _) =>
            {
                Interlocked.Increment(ref rescheduleCalls);
                status = OutboxDeliveryStatus.Pending;
                return Task.FromResult(true);
            },
            OnMarkDeadLettered = (_, _, _, _) =>
            {
                Interlocked.Increment(ref deadLetterCalls);
                status = OutboxDeliveryStatus.DeadLettered;
                return Task.FromResult(true);
            },
            OnReleaseLease = (_, _, _) =>
            {
                Interlocked.Increment(ref releaseCalls);
                status = OutboxDeliveryStatus.Pending;
                return Task.FromResult(true);
            },
        };

        using var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(logCapture));

        var pub = new FakeEnvelopePublisher((_, _, _) => Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: true)));
        var dispatcher = CreateDispatcher(
            fakeStore,
            pub,
            new FakeBusState(isStarted: true),
            new OutboxDispatcherOptions(),
            loggerFactory.CreateLogger<OutboxDispatcher>());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(1, processed);
        Assert.Equal(1, markCalls);
        Assert.Equal(0, rescheduleCalls);
        Assert.Equal(0, deadLetterCalls);
        Assert.Equal(0, releaseCalls);
        Assert.Equal(OutboxDeliveryStatus.Leased, status);
        Assert.Contains(logCapture.Messages, m => m.Contains("IOException", StringComparison.Ordinal));
    }

    private static int ReserveUnusedTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static OutboxDispatcher CreateDispatcher(
        IOutboxStore store,
        ITransportEnvelopePublisher publisher,
        IMessageBusState busState,
        OutboxDispatcherOptions options,
        ILogger<OutboxDispatcher>? logger = null,
        TimeProvider? timeProvider = null)
    {
        var topology = new FakeTopology("mem");
        return new OutboxDispatcher(
            store,
            publisher,
            topology,
            busState,
            Options.Create(options),
            logger,
            timeProvider);
    }

    private static async Task<Guid> InsertDeliveryAsync(
        string connectionString,
        string transportName,
        string messageId,
        string payload = "{}",
        string headersJson = "{}",
        string destination = "publish:orders.order-created/v1",
        int initialAttemptCount = 0)
    {
        var msgId = Guid.NewGuid();
        var delId = Guid.NewGuid();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                (@msgId, @messageId, N'orders.order-created', 1, N'application/json', @payload, @headers, SYSUTCDATETIME());

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount)
            VALUES
                (@delId, @msgId, @transport, @destination, 0, @attempts);
            """;
        cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
        cmd.Parameters.Add("@delId", SqlDbType.UniqueIdentifier).Value = delId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@payload", SqlDbType.NVarChar, -1).Value = payload;
        cmd.Parameters.Add("@headers", SqlDbType.NVarChar, -1).Value = headersJson;
        cmd.Parameters.Add("@transport", SqlDbType.NVarChar, 128).Value = transportName;
        cmd.Parameters.Add("@destination", SqlDbType.NVarChar, 512).Value = destination;
        cmd.Parameters.Add("@attempts", SqlDbType.Int).Value = initialAttemptCount;
        await cmd.ExecuteNonQueryAsync();
        return delId;
    }

    private static async Task<(OutboxDeliveryStatus Status, int AttemptCount, string? LastError, bool NextAttemptInFuture)> ReadDeliveryStateAsync(
        string connectionString,
        Guid deliveryId)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT Status, AttemptCount, LastError,
                   CASE WHEN NextAttemptAtUtc > SYSUTCDATETIME() THEN 1 ELSE 0 END
            FROM [messaging].[OutboxDeliveries]
            WHERE Id = @id;
            """;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
        await using var reader = await cmd.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (
            (OutboxDeliveryStatus)reader.GetByte(0),
            reader.GetInt32(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.GetInt32(3) == 1);
    }

    private sealed class FakeTopology(params string[] transports) : IMessagingTopology
    {
        public string DefaultTransport => transports[0];

        public IReadOnlyList<string> Transports => transports;

        public IReadOnlyList<EndpointDefinition> Endpoints => Array.Empty<EndpointDefinition>();

        public IReadOnlyDictionary<string, Type> EndpointConsumers => new Dictionary<string, Type>();
    }

    private sealed class FakeBusState : IMessageBusState
    {
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ITransportCapabilities _capabilities;
        private volatile bool _isStarted;

        public FakeBusState(bool isStarted, bool publisherConfirms = true)
        {
            _isStarted = isStarted;
            _capabilities = new TransportCapabilities { PublisherConfirms = publisherConfirms };
            if (isStarted)
            {
                _started.TrySetResult();
            }
        }

        public bool IsStarted => _isStarted;

        public Task WhenStarted(CancellationToken cancellationToken = default) =>
            _started.Task.WaitAsync(cancellationToken);

        public ITransportCapabilities GetTransportCapabilities(string transportName)
        {
            if (!_isStarted)
            {
                throw new InvalidOperationException("Bus not started.");
            }

            return _capabilities;
        }

        public void SetStarted()
        {
            _isStarted = true;
            _started.TrySetResult();
        }
    }

    private sealed class NoConfirmFakeTransport : IMessageTransport
    {
        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = false,
        };

        public ITransportPublisher Publisher { get; } = new NoOpTransportPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class NoOpTransportPublisher : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(false, true));
            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(false, true));
        }

        private sealed class NoOpProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    private sealed class InterceptingOutboxStore(IOutboxStore inner, Action<CancellationToken>? onBeforeReschedule = null) : IOutboxStore
    {
        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
            int batchSize,
            TimeSpan leaseDuration,
            IReadOnlyCollection<string> transportNames,
            CancellationToken cancellationToken = default) =>
            inner.Claim(batchSize, leaseDuration, transportNames, cancellationToken);

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            inner.MarkPublished(deliveryId, leaseToken, cancellationToken);

        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default)
        {
            onBeforeReschedule?.Invoke(cancellationToken);
            return inner.Reschedule(deliveryId, leaseToken, delay, error, cancellationToken);
        }

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default) =>
            inner.MarkDeadLettered(deliveryId, leaseToken, error, cancellationToken);

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            inner.ReleaseLease(deliveryId, leaseToken, cancellationToken);
    }

    private sealed class FakeEnvelopePublisher(Func<string, MessageEnvelope, CancellationToken, Task<TransportPublishResult>> onPublish)
        : ITransportEnvelopePublisher
    {
        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            onPublish(transportName, envelope, cancellationToken);

        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            onPublish(transportName, envelope, cancellationToken);
    }

    private sealed class FakeOutboxStore : IOutboxStore
    {
        public Func<CancellationToken, IReadOnlyList<ClaimedOutboxDelivery>>? OnClaim { get; set; }
        public Func<Guid, Guid, CancellationToken, Task<bool>>? OnMarkPublished { get; set; }
        public Func<Guid, Guid, TimeSpan, string, CancellationToken, Task<bool>>? OnReschedule { get; set; }
        public Func<Guid, Guid, string, CancellationToken, Task<bool>>? OnMarkDeadLettered { get; set; }
        public Func<Guid, Guid, CancellationToken, Task<bool>>? OnReleaseLease { get; set; }

        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
            int batchSize,
            TimeSpan leaseDuration,
            IReadOnlyCollection<string> transportNames,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(OnClaim is null ? Array.Empty<ClaimedOutboxDelivery>() : OnClaim(cancellationToken));

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            OnMarkPublished is null ? Task.FromResult(true) : OnMarkPublished(deliveryId, leaseToken, cancellationToken);

        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default) =>
            OnReschedule is null ? Task.FromResult(true) : OnReschedule(deliveryId, leaseToken, delay, error, cancellationToken);

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default) =>
            OnMarkDeadLettered is null ? Task.FromResult(true) : OnMarkDeadLettered(deliveryId, leaseToken, error, cancellationToken);

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            OnReleaseLease is null ? Task.FromResult(true) : OnReleaseLease(deliveryId, leaseToken, cancellationToken);
    }
}
