using System.Collections.Concurrent;
using System.Data;
using System.Net;
using System.Net.Sockets;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class Phase6CleanupAndValidationTests(SqlServerContainerFixture fixture)
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task Retry_WithInbox_EachAttemptRollsBack_FinalCommitOnce()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var attempts = 0;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new RetryAttemptState(() => Interlocked.Increment(ref attempts), done));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RetryingInventoryConsumer>();
                    m.ConfigureEndpoint<RetryingInventoryConsumer>(e =>
                    {
                        e.Name = "inv-retry-inbox";
                        e.Retry = new RetryPolicyOptions
                        {
                            MaxAttempts = 3,
                            InitialDelay = TimeSpan.Zero,
                            MaxDelay = TimeSpan.Zero,
                            JitterFactor = 0,
                        };
                    });
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RetryingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            await host.Services.GetRequiredService<IPublishEndpoint>()
                .Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-RETRY-INBOX", 50m));

            await done.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await WaitUntilAsync(async () =>
                await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];") == 1);

            Assert.Equal(3, Volatile.Read(ref attempts));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations] WHERE OrderNumber = N'ORD-RETRY-INBOX';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Retry_InboxDuplicateAfterRedelivery_Acked()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var fakeTime = new FakeTimeProvider();
        var crashCount = 0;
        var consumerRuns = 0;
        var outerCompletes = 0;
        var duplicateAcked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var redeliveryScheduled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        DelayedRedeliveryTestTransport? transportRef = null;

        var hooks = new InboxTestHooks
        {
            AfterCommit = () =>
            {
                if (Interlocked.Increment(ref crashCount) == 1)
                {
                    throw new InvalidOperationException("Simulated failure after inbox commit before ACK");
                }

                return Task.CompletedTask;
            },
        };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton<TimeProvider>(fakeTime);
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(hooks);
                services.AddSingleton(new DuplicateAfterRedeliveryState(
                    () => Interlocked.Increment(ref consumerRuns),
                    () =>
                    {
                        if (Interlocked.Increment(ref outerCompletes) >= 1)
                        {
                            duplicateAcked.TrySetResult();
                        }
                    }));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<DelayedRedeliveryTestTransport>("delayed", t =>
                    {
                        t.TimeProvider = fakeTime;
                        t.OnRedeliveryScheduled = () => redeliveryScheduled.TrySetResult();
                        transportRef = t;
                    });
                    m.AddConsumer<RedeliveryDuplicateConsumer>();
                    m.ConfigureEndpoint<RedeliveryDuplicateConsumer>(e =>
                    {
                        e.Name = "inv-redeliv-dup";
                        e.Redelivery = new RedeliveryPolicyOptions();
                        e.Redelivery.Intervals.Add(TimeSpan.FromSeconds(5));
                    });
                    m.UseConsumeMiddleware<OuterCompletionMiddleware>();
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RedeliveryDuplicateConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            await host.Services.GetRequiredService<IPublishEndpoint>()
                .Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-REDELIV-DUP", 70m));

            await redeliveryScheduled.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
            Assert.False(duplicateAcked.Task.IsCompleted);

            fakeTime.Advance(TimeSpan.FromSeconds(5));

            await duplicateAcked.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Empty(transportRef!.DeadLetters);
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Cleanup_HostedService_Enabled_DeletesOnlyEligible_NeverPendingLeasedDeadLettered()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        await InsertOutboxAsync(db.ConnectionString, "hc-old-pub", OutboxDeliveryStatus.Published, publishedHoursAgo: 48);
        await InsertOutboxAsync(db.ConnectionString, "hc-recent-pub", OutboxDeliveryStatus.Published, publishedHoursAgo: 1);
        await InsertOutboxAsync(db.ConnectionString, "hc-old-pending", OutboxDeliveryStatus.Pending, createdHoursAgo: 48);
        await InsertOutboxAsync(db.ConnectionString, "hc-old-leased", OutboxDeliveryStatus.Leased, createdHoursAgo: 48);
        await InsertOutboxAsync(db.ConnectionString, "hc-old-dlq", OutboxDeliveryStatus.DeadLettered, createdHoursAgo: 48);
        await InsertInboxAsync(db.ConnectionString, "hc-inbox-old", processedHoursAgo: 48);
        await InsertInboxAsync(db.ConnectionString, "hc-inbox-recent", processedHoursAgo: 1);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterMessagingCleanup(o =>
                {
                    o.Enabled = true;
                    o.Interval = TimeSpan.FromSeconds(10);
                    o.PublishedOutboxRetention = TimeSpan.FromHours(24);
                    o.ProcessedInboxRetention = TimeSpan.FromHours(24);
                    o.BatchSize = 10;
                    o.MaxBatchesPerRun = 10;
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            await WaitUntilAsync(async () =>
                await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'hc-old-pub';") == 0
                && await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE MessageId = N'hc-inbox-old';") == 0);

            var remainingOutbox = await QueryStringsAsync(db.ConnectionString, "SELECT MessageId FROM [messaging].[OutboxMessages] ORDER BY MessageId;");
            Assert.Equal(["hc-old-dlq", "hc-old-leased", "hc-old-pending", "hc-recent-pub"], remainingOutbox);

            var remainingInbox = await QueryStringsAsync(db.ConnectionString, "SELECT MessageId FROM [messaging].[InboxMessages] ORDER BY MessageId;");
            Assert.Equal(["hc-inbox-recent"], remainingInbox);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Cleanup_TwoReplicasConcurrently_Safe()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        for (var i = 0; i < 60; i++)
        {
            await InsertOutboxAsync(db.ConnectionString, $"rep-old-{i}", OutboxDeliveryStatus.Published, publishedHoursAgo: 48);
            await InsertInboxAsync(db.ConnectionString, $"rep-inbox-old-{i}", processedHoursAgo: 48);
        }

        await InsertOutboxAsync(db.ConnectionString, "rep-keep-recent", OutboxDeliveryStatus.Published, publishedHoursAgo: 1);
        await InsertInboxAsync(db.ConnectionString, "rep-inbox-keep", processedHoursAgo: 1);

        var store = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        var replica1 = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                PublishedOutboxRetention = TimeSpan.FromHours(24),
                ProcessedInboxRetention = TimeSpan.FromHours(24),
                BatchSize = 10,
                MaxBatchesPerRun = 20,
            }),
            store);
        var replica2 = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                PublishedOutboxRetention = TimeSpan.FromHours(24),
                ProcessedInboxRetention = TimeSpan.FromHours(24),
                BatchSize = 10,
                MaxBatchesPerRun = 20,
            }),
            store);

        using var barrier = new Barrier(2);
        var t1 = Task.Run(async () =>
        {
            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
            return await replica1.RunOnceAsync(CancellationToken.None);
        });
        var t2 = Task.Run(async () =>
        {
            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
            return await replica2.RunOnceAsync(CancellationToken.None);
        });

        var counts = await Task.WhenAll(t1, t2);
        Assert.Equal(120, counts[0] + counts[1]);
        Assert.Equal(["rep-keep-recent"], await QueryStringsAsync(db.ConnectionString, "SELECT MessageId FROM [messaging].[OutboxMessages];"));
        Assert.Equal(["rep-inbox-keep"], await QueryStringsAsync(db.ConnectionString, "SELECT MessageId FROM [messaging].[InboxMessages];"));
    }

    [Fact]
    public async Task Cleanup_StatusAgeMatrix_ExactRemainingSet()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var now = new DateTimeOffset(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
        var fakeTime = new FakeTimeProvider(now);
        var retention = TimeSpan.FromHours(2);
        var cutoff = now.UtcDateTime - retention;

        var older = cutoff.AddMilliseconds(-1); // cutoff + 1ms old => ELIGIBLE
        var exact = cutoff;                      // exact cutoff    => KEPT
        var newer = cutoff.AddMilliseconds(1);   // cutoff - 1ms old => KEPT

        var expectedRemainingOutbox = new List<string>();
        var expectedRemainingInbox = new List<string>();

        // 1. Single-delivery status {0,1,2,3} x {older, exact, newer}.
        foreach (var status in new[] { OutboxDeliveryStatus.Pending, OutboxDeliveryStatus.Leased, OutboxDeliveryStatus.Published, OutboxDeliveryStatus.DeadLettered })
        {
            foreach (var (label, ts) in new[] { ("older", older), ("exact", exact), ("newer", newer) })
            {
                var msgId = $"single-s{(int)status}-{label}";
                await InsertOutboxWithTimestampAsync(db.ConnectionString, msgId, status, ts);
                if (!(status == OutboxDeliveryStatus.Published && ts < cutoff))
                {
                    expectedRemainingOutbox.Add(msgId);
                }
            }
        }

        // 2. 3-delivery message: all Published & older => DELETED.
        await InsertMultiDeliveryOutboxAsync(
            db.ConnectionString,
            "multi-all-pub-old",
            [
                ("t1", OutboxDeliveryStatus.Published, older),
                ("t2", OutboxDeliveryStatus.Published, older),
                ("t3", OutboxDeliveryStatus.Published, older),
            ]);

        // 3. 3-delivery message: 2 Published older + 1 Published at exact cutoff => KEPT.
        await InsertMultiDeliveryOutboxAsync(
            db.ConnectionString,
            "multi-pub-mixed-exact",
            [
                ("t1", OutboxDeliveryStatus.Published, older),
                ("t2", OutboxDeliveryStatus.Published, older),
                ("t3", OutboxDeliveryStatus.Published, exact),
            ]);
        expectedRemainingOutbox.Add("multi-pub-mixed-exact");

        // 4. 3-delivery messages: 2 Published older + 1 non-Published (0, 1, 3) => KEPT.
        foreach (var otherStatus in new[] { OutboxDeliveryStatus.Pending, OutboxDeliveryStatus.Leased, OutboxDeliveryStatus.DeadLettered })
        {
            var id = $"multi-mixed-s{(int)otherStatus}";
            await InsertMultiDeliveryOutboxAsync(
                db.ConnectionString,
                id,
                [
                    ("t1", OutboxDeliveryStatus.Published, older),
                    ("t2", OutboxDeliveryStatus.Published, older),
                    ("t3", otherStatus, older),
                ]);
            expectedRemainingOutbox.Add(id);
        }

        // 5. InboxMessages at {older, exact, newer}.
        foreach (var (label, ts) in new[] { ("older", older), ("exact", exact), ("newer", newer) })
        {
            var msgId = $"inbox-{label}";
            await InsertInboxWithTimestampAsync(db.ConnectionString, msgId, ts);
            if (ts >= cutoff)
            {
                expectedRemainingInbox.Add(msgId);
            }
        }

        // 6. SagaStates: active (CompletedAtUtc NULL, old timestamps) + completed at {older, exact, newer}.
        var expectedRemainingSagas = new List<string>();
        await InsertSagaWithTimestampAsync(db.ConnectionString, "saga-matrix", "saga-active-old", "running", completedAtUtc: null, timestampUtc: older);
        expectedRemainingSagas.Add("saga-active-old");

        foreach (var (label, ts) in new[] { ("older", older), ("exact", exact), ("newer", newer) })
        {
            var correlationId = $"saga-completed-{label}";
            await InsertSagaWithTimestampAsync(db.ConnectionString, "saga-matrix", correlationId, "completed", completedAtUtc: ts, timestampUtc: older);
            if (ts >= cutoff)
            {
                expectedRemainingSagas.Add(correlationId);
            }
        }

        var cleanupStore = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging", fakeTime);
        var service = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                PublishedOutboxRetention = retention,
                ProcessedInboxRetention = retention,
                CompletedSagaRetention = retention,
                BatchSize = 5,
                MaxBatchesPerRun = 50,
            }),
            cleanupStore,
            cleanupStore);

        var deleted = await service.RunOnceAsync(CancellationToken.None);
        Assert.Equal(4, deleted); // single-s2-older + multi-all-pub-old + inbox-older + saga-completed-older

        expectedRemainingOutbox.Sort(StringComparer.Ordinal);
        expectedRemainingInbox.Sort(StringComparer.Ordinal);
        expectedRemainingSagas.Sort(StringComparer.Ordinal);

        var actualOutbox = await QueryStringsAsync(db.ConnectionString, "SELECT MessageId FROM [messaging].[OutboxMessages] ORDER BY MessageId;");
        var actualInbox = await QueryStringsAsync(db.ConnectionString, "SELECT MessageId FROM [messaging].[InboxMessages] ORDER BY MessageId;");
        var actualSagas = await QueryStringsAsync(db.ConnectionString, "SELECT CorrelationId FROM [messaging].[SagaStates] ORDER BY CorrelationId;");

        Assert.Equal(expectedRemainingOutbox, actualOutbox);
        Assert.Equal(expectedRemainingInbox, actualInbox);
        Assert.Equal(expectedRemainingSagas, actualSagas);
    }

    [Fact]
    public async Task InboxWithRetryingStrategy_MaxAttemptsGt1_Warns3005()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var logCapture = new CapturingLoggerProvider();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(logCapture);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o =>
                    o.UseSqlServer(db.ConnectionString, sql => sql.EnableRetryOnFailure()));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RetryingStrategyDummyConsumer>();
                    m.ConfigureEndpoint<RetryingStrategyDummyConsumer>(e =>
                    {
                        e.Name = "inv-b5-warn";
                        e.Retry = new RetryPolicyOptions { MaxAttempts = 3 };
                    });
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RetryingStrategyDummyConsumer)));
            })
            .Build();

        // Must NOT fail startup; logs Warning 3005 with multiplication note.
        await host.StartAsync();
        await host.StopAsync();

        var warn = Assert.Single(logCapture.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3005);
        Assert.Contains("effective attempts = MaxAttempts", warn.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task DatabaseTarget_LocalhostVsDot_Passes_NoProbeNeeded()
    {
        // Both points to unreachable port 1 -> proves normalized comparison passes with zero SQL I/O.
        var dbConn = $"Server=localhost,1;Database=aster_norm_db;User Id=sa;Password={Sentinel};Encrypt=False;TrustServerCertificate=True;";
        var storeConn = $"Server=tcp:.,1433;Database=ASTER_NORM_DB;User Id=sa;Password={Sentinel};Encrypt=False;TrustServerCertificate=True;";

        // Wait: port 1 vs default 1433 would differ after port preservation; test matching port 1 and matching default 1433.
        var dbConnSamePort = $"Server=tcp:localhost,1;Database=aster_norm_db;User Id=sa;Password={Sentinel};Encrypt=False;TrustServerCertificate=True;";
        var storeConnSamePort = $"Server=.,1;Database=ASTER_NORM_DB;User Id=sa;Password={Sentinel};Encrypt=False;TrustServerCertificate=True;";

        using var host1 = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(dbConnSamePort));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(storeConnSamePort);
            })
            .Build();

        await host1.StartAsync();
        await host1.StopAsync();

        // Also test default port 1433 omitted vs tcp:.,1433 and ::1 vs 127.0.0.1.
        var dbConnDefaultPort = $"Server=::1;Database=aster_norm_db;User Id=sa;Password={Sentinel};Encrypt=False;TrustServerCertificate=True;";
        using var host2 = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(dbConnDefaultPort));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(storeConn);
            })
            .Build();

        await host2.StartAsync();
        await host2.StopAsync();
    }

    [Fact]
    public async Task DatabaseTarget_DifferentAliasSameServer_ProbePasses()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Build a non-normalized alias (127.0.0.2 or local IPv4) that still reaches the same SQL container.
        var parsed = new SqlConnectionStringBuilder(db.ConnectionString);
        var hostAlias = await FindReachableNonNormalizedAliasAsync(parsed);
        var aliasConn = new SqlConnectionStringBuilder(db.ConnectionString)
        {
            DataSource = hostAlias,
        }.ConnectionString;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(aliasConn);
            })
            .Build();

        await host.StartAsync();
        await host.StopAsync();
    }

    [Fact]
    public async Task DatabaseTarget_DifferentDatabase_Fails_NoNamesInError()
    {
        await using var db1 = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var db2 = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db1.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(db2.ConnectionString);
            })
            .Build();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
        var text = ex.ToString();
        Assert.DoesNotContain(db1.DatabaseName, text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(db2.DatabaseName, text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("AsterTest!Passw0rd2026", text, StringComparison.Ordinal);
        Assert.Null(ex.InnerException);
    }

    [Fact]
    public async Task DatabaseTarget_ProbeUnreachable_FailsClosed_NoNames()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var deadPort = ReserveUnusedTcpPort();
        var unreachableConn = $"Server=127.0.0.2,{deadPort};Database={db.DatabaseName};User Id=sa;Password={Sentinel};Encrypt=False;TrustServerCertificate=True;Connect Timeout=1;";

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(unreachableConn);
            })
            .Build();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
        var text = ex.ToString();
        Assert.Contains("could not verify", text, StringComparison.Ordinal);
        Assert.Contains("connection failed", text, StringComparison.Ordinal);
        Assert.Null(ex.InnerException);
        Assert.DoesNotContain(Sentinel, text, StringComparison.Ordinal);
        Assert.DoesNotContain(db.DatabaseName, text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("127.0.0.2", text, StringComparison.Ordinal);
    }

    private static async Task<string> FindReachableNonNormalizedAliasAsync(SqlConnectionStringBuilder baseBuilder)
    {
        var portSuffix = string.Empty;
        var comma = baseBuilder.DataSource.IndexOf(',', StringComparison.Ordinal);
        if (comma >= 0)
        {
            portSuffix = baseBuilder.DataSource[comma..];
        }

        var candidates = new List<string>
        {
            "127.0.0.2" + portSuffix,
            Dns.GetHostName() + portSuffix,
        };

        foreach (var addr in await Dns.GetHostAddressesAsync(Dns.GetHostName()))
        {
            if (addr.AddressFamily == AddressFamily.InterNetwork)
            {
                candidates.Add(addr + portSuffix);
            }
        }

        foreach (var candidate in candidates)
        {
            var probeBuilder = new SqlConnectionStringBuilder(baseBuilder.ConnectionString)
            {
                DataSource = candidate,
                ConnectTimeout = 2,
            };
            try
            {
                await using var conn = new SqlConnection(probeBuilder.ConnectionString);
                await conn.OpenAsync();
                return candidate;
            }
            catch
            {
                // Try next alias.
            }
        }

        throw new InvalidOperationException("No reachable non-normalized alias found for local SQL Server container.");
    }

    private static int ReserveUnusedTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static async Task InsertOutboxAsync(
        string connectionString,
        string messageId,
        OutboxDeliveryStatus status,
        int publishedHoursAgo = 0,
        int createdHoursAgo = 0)
    {
        var msgId = Guid.NewGuid();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                (@msgId, @messageId, N'orders.order-created', 1, N'application/json', N'{}', N'{}', DATEADD(hour, -@createdHrs, SYSUTCDATETIME()));

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, DeadLetteredAtUtc, LeaseToken, LeaseUntilUtc)
            VALUES
                (NEWID(), @msgId, N'mem', N'publish:orders.order-created/v1', @status, 1,
                 CASE WHEN @status = 2 THEN DATEADD(hour, -@pubHrs, SYSUTCDATETIME()) ELSE NULL END,
                 CASE WHEN @status = 3 THEN DATEADD(hour, -@createdHrs, SYSUTCDATETIME()) ELSE NULL END,
                 CASE WHEN @status = 1 THEN NEWID() ELSE NULL END,
                 CASE WHEN @status = 1 THEN DATEADD(minute, 5, SYSUTCDATETIME()) ELSE NULL END);
            """;
        cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@status", SqlDbType.TinyInt).Value = (byte)status;
        cmd.Parameters.Add("@pubHrs", SqlDbType.Int).Value = publishedHoursAgo;
        cmd.Parameters.Add("@createdHrs", SqlDbType.Int).Value = createdHoursAgo;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task InsertOutboxWithTimestampAsync(
        string connectionString,
        string messageId,
        OutboxDeliveryStatus status,
        DateTime timestampUtc) =>
        await InsertMultiDeliveryOutboxAsync(
            connectionString,
            messageId,
            [("mem", status, timestampUtc)]);

    private static async Task InsertMultiDeliveryOutboxAsync(
        string connectionString,
        string messageId,
        IReadOnlyList<(string Transport, OutboxDeliveryStatus Status, DateTime TimestampUtc)> deliveries)
    {
        var msgId = Guid.NewGuid();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                (@msgId, @messageId, N'orders.order-created', 1, N'application/json', N'{}', N'{}', @created);
            """;
        cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@created", SqlDbType.DateTime2).Value = deliveries[0].TimestampUtc;
        await cmd.ExecuteNonQueryAsync();

        foreach (var (transport, status, ts) in deliveries)
        {
            await using var dcmd = conn.CreateCommand();
            dcmd.CommandText = """
                INSERT INTO [messaging].[OutboxDeliveries]
                    (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, CreatedAtUtc, NextAttemptAtUtc, PublishedAtUtc, DeadLetteredAtUtc, LeaseToken, LeaseUntilUtc)
                VALUES
                    (NEWID(), @msgId, @transport, N'publish:orders.order-created/v1', @status, 1, @ts, @ts,
                     CASE WHEN @status = 2 THEN @ts ELSE NULL END,
                     CASE WHEN @status = 3 THEN @ts ELSE NULL END,
                     CASE WHEN @status = 1 THEN NEWID() ELSE NULL END,
                     CASE WHEN @status = 1 THEN DATEADD(minute, 5, @ts) ELSE NULL END);
                """;
            dcmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
            dcmd.Parameters.Add("@transport", SqlDbType.NVarChar, 128).Value = transport;
            dcmd.Parameters.Add("@status", SqlDbType.TinyInt).Value = (byte)status;
            dcmd.Parameters.Add("@ts", SqlDbType.DateTime2).Value = ts;
            await dcmd.ExecuteNonQueryAsync();
        }
    }

    private static async Task InsertInboxAsync(string connectionString, string messageId, int processedHoursAgo)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[InboxMessages] (ConsumerName, TransportName, MessageId, MessageType, ProcessedAtUtc)
            VALUES (N'ep-1', N'mem', @messageId, N'orders.order-created', DATEADD(hour, -@hrs, SYSUTCDATETIME()));
            """;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@hrs", SqlDbType.Int).Value = processedHoursAgo;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task InsertInboxWithTimestampAsync(string connectionString, string messageId, DateTime processedAtUtc)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[InboxMessages] (ConsumerName, TransportName, MessageId, MessageType, ProcessedAtUtc)
            VALUES (N'ep-1', N'mem', @messageId, N'orders.order-created', @ts);
            """;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@ts", SqlDbType.DateTime2).Value = processedAtUtc;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task InsertSagaWithTimestampAsync(
        string connectionString,
        string sagaName,
        string correlationId,
        string state,
        DateTime? completedAtUtc,
        DateTime timestampUtc)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[SagaStates]
                (SagaName, CorrelationId, TenantId, CurrentState, Data, CreatedAtUtc, UpdatedAtUtc, CompletedAtUtc)
            VALUES
                (@sagaName, @correlationId, NULL, @state, N'{}', @ts, @ts, @completedAt);
            """;
        cmd.Parameters.Add("@sagaName", SqlDbType.NVarChar, 200).Value = sagaName;
        cmd.Parameters.Add("@correlationId", SqlDbType.NVarChar, 128).Value = correlationId;
        cmd.Parameters.Add("@state", SqlDbType.NVarChar, 128).Value = state;
        cmd.Parameters.Add("@ts", SqlDbType.DateTime2).Value = timestampUtc;
        cmd.Parameters.Add("@completedAt", SqlDbType.DateTime2).Value = completedAtUtc.HasValue ? completedAtUtc.Value : DBNull.Value;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<List<string>> QueryStringsAsync(string connectionString, string sql)
    {
        var list = new List<string>();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            list.Add(reader.GetString(0));
        }

        return list;
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(10));
        while (!await predicate())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Condition was not satisfied before timeout.");
            }

            await Task.Delay(25);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(10));
        while (!predicate())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Condition was not satisfied before timeout.");
            }

            await Task.Delay(25);
        }
    }

    private sealed record RetryAttemptState(Func<int> IncrementAttempt, TaskCompletionSource Done);

    private sealed record DuplicateAfterRedeliveryState(Action OnRun, Action OnOuterComplete);

    private sealed class RetryingInventoryConsumer(InventoryDbContext db, RetryAttemptState state) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            var attempt = state.IncrementAttempt();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });

            if (attempt < 3)
            {
                throw new TimeoutException($"Transient failure on attempt {attempt}");
            }

            state.Done.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class RedeliveryDuplicateConsumer(InventoryDbContext db, DuplicateAfterRedeliveryState state) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            state.OnRun();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });
            return Task.CompletedTask;
        }
    }

    private sealed class OuterCompletionMiddleware(DuplicateAfterRedeliveryState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next();
            state.OnOuterComplete();
        }
    }

    private sealed class RetryingStrategyDummyConsumer : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context) => Task.CompletedTask;
    }

    private sealed class DelayedRedeliveryTestTransport : IMessageTransport, ITransportRedeliveryScheduler
    {
        private readonly ConcurrentDictionary<string, (EndpointDefinition Endpoint, TransportMessageHandler Handler)> _endpoints = new(StringComparer.Ordinal);
        private readonly ConcurrentQueue<TransportMessage> _deadLetters = new();
        private readonly ConcurrentBag<ITimer> _timers = [];
        private readonly CancellationTokenSource _stopCts = new();
        private int _disposed;
        private string _transportName = "delayed";

        public TimeProvider TimeProvider { get; set; } = TimeProvider.System;

        public Action? OnRedeliveryScheduled { get; set; }

        public IReadOnlyCollection<TransportMessage> DeadLetters => _deadLetters.ToArray();

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            DelayedRedelivery = true,
            MessagingSystem = "delayed_test",
        };

        public ITransportPublisher Publisher => new TestPublisher(this);

        public IEndpointProvisioner Provisioner => new TestProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default)
        {
            _transportName = transportName;
            return Task.CompletedTask;
        }

        public async Task Stop(CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            await _stopCts.CancelAsync();
            foreach (var timer in _timers)
            {
                await timer.DisposeAsync();
            }
        }

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler)
        {
            _endpoints[endpoint.Name] = (endpoint, handler);
            return new TestConsumer(endpoint);
        }

        public Task ScheduleRedelivery(TransportMessage message, TimeSpan delay, int redeliveryCount, CancellationToken cancellationToken = default)
        {
            var timer = TimeProvider.CreateTimer(_ =>
            {
                var redelivered = new TransportMessage(
                    message.Envelope,
                    _transportName,
                    message.EndpointName,
                    message.DeliveryCount + 1,
                    redeliveryCount);
                _ = DeliverAsync(redelivered);
            }, state: null, delay, Timeout.InfiniteTimeSpan);
            _timers.Add(timer);
            OnRedeliveryScheduled?.Invoke();
            return Task.CompletedTask;
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            await _stopCts.CancelAsync();
            foreach (var timer in _timers)
            {
                await timer.DisposeAsync();
            }

            _stopCts.Dispose();
        }

        private async Task DeliverAsync(TransportMessage msg)
        {
            if (!_endpoints.TryGetValue(msg.EndpointName, out var entry))
            {
                return;
            }

            try
            {
                await entry.Handler(msg, _stopCts.Token);
            }
            catch (OperationCanceledException) when (_stopCts.IsCancellationRequested)
            {
            }
            catch
            {
                _deadLetters.Enqueue(msg);
            }
        }

        private sealed class TestPublisher(DelayedRedeliveryTestTransport owner) : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
            {
                var routed = false;
                foreach (var (ep, _) in owner._endpoints.Values)
                {
                    if (ep.MessageTypes.Any(mt => mt.Name == envelope.MessageType && mt.Version == envelope.SchemaVersion))
                    {
                        routed = true;
                        var msg = new TransportMessage(envelope, owner._transportName, ep.Name, 1, 0);
                        _ = Task.Run(() => owner.DeliverAsync(msg), CancellationToken.None);
                    }
                }

                return Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: routed));
            }

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
            {
                if (!owner._endpoints.ContainsKey(destination))
                {
                    return Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: false));
                }

                var msg = new TransportMessage(envelope, owner._transportName, destination, 1, 0);
                _ = Task.Run(() => owner.DeliverAsync(msg), CancellationToken.None);
                return Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: true));
            }
        }

        private sealed class TestProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }

        private sealed class TestConsumer(EndpointDefinition endpoint) : ITransportConsumer
        {
            public EndpointDefinition Endpoint => endpoint;
            public Task Start(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
