using System.Collections.Concurrent;
using System.Data;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Microsoft.Data.SqlClient;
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
        var id1 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-unavail-1");
        var id2 = await InsertDeliveryAsync(db.ConnectionString, "mem", "msg-unavail-2");
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        var pub = new FakeEnvelopePublisher((_, _, _) =>
            Task.FromException<TransportPublishResult>(new MessagingException("RabbitMQ transport is not currently connected to the broker.")));

        var dispatcher = CreateDispatcher(store, pub, new FakeBusState(isStarted: true), new OutboxDispatcherOptions { MaxAttempts = 2 });
        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(0, processed);

        foreach (var id in new[] { id1, id2 })
        {
            var (status, attempts, _, _) = await ReadDeliveryStateAsync(db.ConnectionString, id);
            Assert.Equal(OutboxDeliveryStatus.Pending, status);
            Assert.Equal(0, attempts);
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
        private volatile bool _isStarted;

        public FakeBusState(bool isStarted)
        {
            _isStarted = isStarted;
            if (isStarted)
            {
                _started.TrySetResult();
            }
        }

        public bool IsStarted => _isStarted;

        public Task WhenStarted(CancellationToken cancellationToken = default) =>
            _started.Task.WaitAsync(cancellationToken);

        public void SetStarted()
        {
            _isStarted = true;
            _started.TrySetResult();
        }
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

        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
            int batchSize,
            TimeSpan leaseDuration,
            IReadOnlyCollection<string> transportNames,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(OnClaim is null ? Array.Empty<ClaimedOutboxDelivery>() : OnClaim(cancellationToken));

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) => Task.FromResult(true);

        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default) => Task.FromResult(true);

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default) => Task.FromResult(true);

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) => Task.FromResult(true);
    }
}
