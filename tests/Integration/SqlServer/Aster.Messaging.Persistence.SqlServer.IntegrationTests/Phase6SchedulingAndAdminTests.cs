using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Xml.Linq;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class Phase6SchedulingAndAdminTests(SqlServerContainerFixture fixture)
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task NotBefore_PlusOneDay_NotClaimable_ThenBackdated_Claimable()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();
        var store = sp.GetRequiredService<IOutboxStore>();

        await outbox.EnqueueAsync(
            new OrderCreatedEvent(Guid.NewGuid(), "ORD-PLUS-1D", 50m),
            new OutboxPublishOptions
            {
                MessageId = "scheduled-plus-1d",
                NotBefore = DateTimeOffset.UtcNow.AddDays(1),
            });
        await ordersDb.SaveChangesAsync();

        // Not claimable before NotBefore.
        Assert.Empty(await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]));

        // Backdate NextAttemptAtUtc directly in SQL to SYSUTCDATETIME() -> immediately claimable.
        await db.ExecuteSqlAsync("""
            UPDATE d
            SET d.NextAttemptAtUtc = SYSUTCDATETIME()
            FROM [messaging].[OutboxDeliveries] d
            INNER JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId
            WHERE m.MessageId = N'scheduled-plus-1d';
            """);

        var claimed = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
        var item = Assert.Single(claimed);
        Assert.Equal("scheduled-plus-1d", item.Envelope.MessageId);
    }

    [Fact]
    public async Task NotBefore_Past_ImmediatelyClaimable()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();
        var store = sp.GetRequiredService<IOutboxStore>();

        await outbox.EnqueueAsync(
            new OrderCreatedEvent(Guid.NewGuid(), "ORD-PAST", 15m),
            new OutboxPublishOptions
            {
                MessageId = "scheduled-past",
                NotBefore = DateTimeOffset.UtcNow.AddMinutes(-10),
            });
        await ordersDb.SaveChangesAsync();

        var claimed = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
        Assert.Equal("scheduled-past", Assert.Single(claimed).Envelope.MessageId);
    }

    [Fact]
    [Trait("Category", "Slow")]
    public async Task NotBefore_Smoke_TwoSeconds()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();
        var store = sp.GetRequiredService<IOutboxStore>();

        var dbNow = DateTime.SpecifyKind(await db.QueryScalarAsync<DateTime>("SELECT SYSUTCDATETIME();"), DateTimeKind.Utc);
        var notBefore = new DateTimeOffset(dbNow).AddSeconds(2);

        await outbox.EnqueueAsync(
            new OrderCreatedEvent(Guid.NewGuid(), "ORD-SMOKE-2S", 20m),
            new OutboxPublishOptions
            {
                MessageId = "scheduled-smoke-2s",
                NotBefore = notBefore,
            });
        await ordersDb.SaveChangesAsync();

        Assert.Empty(await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]));

        ClaimedOutboxDelivery? claimed = null;
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            var batch = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
            if (batch.Count > 0)
            {
                claimed = batch[0];
                break;
            }

            await Task.Delay(50);
        }

        Assert.NotNull(claimed);
        Assert.Equal("scheduled-smoke-2s", claimed.Envelope.MessageId);
        var claimedAtDb = DateTime.SpecifyKind(await db.QueryScalarAsync<DateTime>("SELECT SYSUTCDATETIME();"), DateTimeKind.Utc);
        Assert.True(claimedAtDb >= notBefore.UtcDateTime, $"Claimed at {claimedAtDb:O} before NotBefore {notBefore.UtcDateTime:O}");
    }

    [Fact]
    public async Task OutboxStatistics_CountsAndOldestAge()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Seed 2 due pending (oldest due = 120s ago, second due = 30s ago), 1 future pending (+1 day),
        // 1 leased, 2 dead-lettered, 3 published.
        await InsertRowAsync(db.ConnectionString, "due-old", OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: -120);
        await InsertRowAsync(db.ConnectionString, "due-new", OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: -30);
        await InsertRowAsync(db.ConnectionString, "future-pending", OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: 86_400);
        await InsertRowAsync(db.ConnectionString, "leased-1", OutboxDeliveryStatus.Leased, nextAttemptOffsetSec: 60);
        await InsertRowAsync(db.ConnectionString, "dlq-1", OutboxDeliveryStatus.DeadLettered, nextAttemptOffsetSec: -10);
        await InsertRowAsync(db.ConnectionString, "dlq-2", OutboxDeliveryStatus.DeadLettered, nextAttemptOffsetSec: -5);
        await InsertRowAsync(db.ConnectionString, "pub-1", OutboxDeliveryStatus.Published, nextAttemptOffsetSec: -10);

        var admin = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var stats = await admin.GetStatistics();

        Assert.Equal(3, stats.Pending); // includes future scheduled pending
        Assert.Equal(1, stats.Leased);
        Assert.Equal(2, stats.DeadLettered);
        Assert.NotNull(stats.OldestPendingAge);
        Assert.InRange(stats.OldestPendingAge!.Value, TimeSpan.FromSeconds(110), TimeSpan.FromSeconds(180));

        // When no due pending deliveries exist, OldestPendingAge is null (even when future pending rows exist).
        await db.ExecuteSqlAsync("DELETE FROM [messaging].[OutboxMessages] WHERE MessageId IN (N'due-old', N'due-new');");
        var statsNoDue = await admin.GetStatistics();
        Assert.Equal(1, statsNoDue.Pending);
        Assert.Null(statsNoDue.OldestPendingAge);
    }

    [Fact]
    public async Task OutboxStatistics_QueryPlan_NoScan()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await BulkSeedDeliveriesAsync(db.ConnectionString, 50_000);

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        // Execute GetStatistics via real store first to verify result sanity.
        var stats = await store.GetStatistics();
        Assert.Equal(35_000, stats.Pending);
        Assert.Equal(5_000, stats.Leased);
        Assert.Equal(5_000, stats.DeadLettered);
        Assert.NotNull(stats.OldestPendingAge);

        // Capture actual SQL Server execution plan (SET STATISTICS XML ON) for the exact GetStatistics command.
        string? planXml = null;
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using (var onCmd = conn.CreateCommand())
            {
                onCmd.CommandText = "SET STATISTICS XML ON;";
                await onCmd.ExecuteNonQueryAsync();
            }

            await using var cmd = conn.CreateCommand();
            cmd.CommandText = SqlServerOutboxStore.BuildGetStatisticsSql("messaging");
            await using var reader = await cmd.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            if (await reader.NextResultAsync() && await reader.ReadAsync())
            {
                planXml = reader.GetString(0);
            }
        }

        Assert.False(string.IsNullOrWhiteSpace(planXml));
        var doc = XDocument.Parse(planXml!);
        XNamespace ns = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";
        var physicalOps = doc.Descendants(ns + "RelOp")
            .Select(e => (string?)e.Attribute("PhysicalOp"))
            .Where(op => op is not null)
            .ToArray();

        Assert.DoesNotContain("Table Scan", physicalOps, StringComparer.OrdinalIgnoreCase);
        Assert.DoesNotContain("Clustered Index Scan", physicalOps, StringComparer.OrdinalIgnoreCase);
        Assert.DoesNotContain("Index Scan", physicalOps, StringComparer.OrdinalIgnoreCase);
        Assert.Contains("Index Seek", physicalOps, StringComparer.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task GetDeadLettered_OrderedOldestFirst()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var id2 = await InsertRowAsync(db.ConnectionString, "dlq-2", OutboxDeliveryStatus.DeadLettered, deadLetterOffsetSec: -60, lastError: "Err2");
        var id1 = await InsertRowAsync(db.ConnectionString, "dlq-1", OutboxDeliveryStatus.DeadLettered, deadLetterOffsetSec: -120, lastError: "Err1");
        var id3 = await InsertRowAsync(db.ConnectionString, "dlq-3", OutboxDeliveryStatus.DeadLettered, deadLetterOffsetSec: -10, lastError: "Err3");
        await InsertRowAsync(db.ConnectionString, "not-dlq", OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: -10);

        var admin = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDeadLettered(0));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDeadLettered(1001));

        var all = await admin.GetDeadLettered(100);
        Assert.Equal(3, all.Count);
        Assert.Equal([id1, id2, id3], all.Select(x => x.DeliveryId).ToArray());
        Assert.Equal(["dlq-1", "dlq-2", "dlq-3"], all.Select(x => x.MessageId).ToArray());

        var topTwo = await admin.GetDeadLettered(2);
        Assert.Equal([id1, id2], topTwo.Select(x => x.DeliveryId).ToArray());
    }

    [Fact]
    public async Task Replay_DeadLetteredOnly_ResetsAttempts()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var dlq1 = await InsertRowAsync(db.ConnectionString, "replay-dlq-1", OutboxDeliveryStatus.DeadLettered, deadLetterOffsetSec: -60, attemptCount: 10, lastError: "Timeout");
        var dlq2 = await InsertRowAsync(db.ConnectionString, "replay-dlq-2", OutboxDeliveryStatus.DeadLettered, deadLetterOffsetSec: -30, attemptCount: 8, lastError: "Error2");
        var pending = await InsertRowAsync(db.ConnectionString, "replay-pending", OutboxDeliveryStatus.Pending, attemptCount: 2);
        var leased = await InsertRowAsync(db.ConnectionString, "replay-leased", OutboxDeliveryStatus.Leased, attemptCount: 1);
        var published = await InsertRowAsync(db.ConnectionString, "replay-pub", OutboxDeliveryStatus.Published, attemptCount: 1);

        var admin = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        await Assert.ThrowsAsync<ArgumentNullException>(() => admin.Replay(null!));

        Assert.Equal(0, await admin.Replay([]));

        var replayed = await admin.Replay([dlq1, pending, leased, published, Guid.NewGuid()]);
        Assert.Equal(1, replayed);

        var status1 = await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{dlq1}';");
        var attempts1 = await db.QueryScalarAsync<int>($"SELECT AttemptCount FROM [messaging].[OutboxDeliveries] WHERE Id = '{dlq1}';");
        var err1 = await db.QueryScalarAsync<string>($"SELECT LastError FROM [messaging].[OutboxDeliveries] WHERE Id = '{dlq1}';");
        var dlqAt1 = await db.QueryScalarAsync<DateTime?>($"SELECT DeadLetteredAtUtc FROM [messaging].[OutboxDeliveries] WHERE Id = '{dlq1}';");

        Assert.Equal((byte)OutboxDeliveryStatus.Pending, status1);
        Assert.Equal(0, attempts1);
        Assert.Null(err1);
        Assert.Null(dlqAt1);

        // Second replay of dlq1 is 0 (already Pending); dlq2 stays DeadLettered until replayed.
        Assert.Equal(0, await admin.Replay([dlq1]));
        Assert.Equal((byte)OutboxDeliveryStatus.DeadLettered, await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{dlq2}';"));
    }

    [Fact]
    public async Task CancelScheduled_AllPending_Deleted()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var msgId = Guid.NewGuid();
        await db.ExecuteSqlAsync($$"""
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                ('{{msgId}}', N'cancel-multi-pending', N'orders.order-created', 1, N'application/json', N'{}', N'{}', SYSUTCDATETIME());

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, NextAttemptAtUtc)
            VALUES
                (NEWID(), '{{msgId}}', N't1', N'publish:orders.order-created/v1', 0, 0, DATEADD(hour, 1, SYSUTCDATETIME())),
                (NEWID(), '{{msgId}}', N't2', N'publish:orders.order-created/v1', 0, 0, DATEADD(hour, 1, SYSUTCDATETIME()));
            """);

        var admin = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        Assert.True(await admin.CancelScheduled("cancel-multi-pending"));
        Assert.False(await admin.CancelScheduled("cancel-multi-pending"));
        Assert.False(await admin.CancelScheduled("does-not-exist"));

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'cancel-multi-pending';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE OutboxMessageId = '{msgId}';"));
    }

    [Fact]
    public async Task CancelScheduled_Leased_False()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Single leased delivery -> false.
        await InsertRowAsync(db.ConnectionString, "cancel-leased", OutboxDeliveryStatus.Leased);

        // Multi-delivery where one is Pending and one is Leased -> false (neither deleted).
        var mixedId = Guid.NewGuid();
        await db.ExecuteSqlAsync($$"""
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                ('{{mixedId}}', N'cancel-mixed', N'orders.order-created', 1, N'application/json', N'{}', N'{}', SYSUTCDATETIME());

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount)
            VALUES
                (NEWID(), '{{mixedId}}', N't1', N'publish:orders.order-created/v1', 0, 0),
                (NEWID(), '{{mixedId}}', N't2', N'publish:orders.order-created/v1', 1, 1);
            """);

        var admin = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        Assert.False(await admin.CancelScheduled("cancel-leased"));
        Assert.False(await admin.CancelScheduled("cancel-mixed"));

        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task CancelScheduled_vs_Claim_ExplicitInterleaving()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        // --- Interleaving 1: Tx A updates Status=1 (holds lock), Cancel on Connection B blocks until A commits -> false ---
        var del1 = await InsertRowAsync(db.ConnectionString, "interleave-1", OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: -10);

        await using (var connA = new SqlConnection(db.ConnectionString))
        {
            await connA.OpenAsync();
            await using var txA = (SqlTransaction)await connA.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await using (var cmdA = connA.CreateCommand())
            {
                cmdA.Transaction = txA;
                cmdA.CommandText = """
                    UPDATE [messaging].[OutboxDeliveries]
                    SET Status = 1, LeaseToken = NEWID(), LeaseUntilUtc = DATEADD(minute, 5, SYSUTCDATETIME()), NextAttemptAtUtc = DATEADD(minute, 5, SYSUTCDATETIME())
                    WHERE Id = @id AND Status = 0;
                    """;
                cmdA.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = del1;
                Assert.Equal(1, await cmdA.ExecuteNonQueryAsync());
            }

            // Prove CancelScheduled SQL genuinely blocks on Tx A's lock via LOCK_TIMEOUT = 150ms (1222).
            await using (var connLockProbe = new SqlConnection(db.ConnectionString))
            {
                await connLockProbe.OpenAsync();
                await using var probeCmd = connLockProbe.CreateCommand();
                probeCmd.CommandText = $"""
                    SET LOCK_TIMEOUT 150;
                    {SqlServerOutboxStore.BuildCancelScheduledSql("messaging")}
                    """;
                probeCmd.Parameters.Add("@id", SqlDbType.NVarChar, 128).Value = "interleave-1";
                var lockEx = await Assert.ThrowsAsync<SqlException>(() => probeCmd.ExecuteNonQueryAsync());
                Assert.Equal(1222, lockEx.Number);
            }

            // Start real store.CancelScheduled on Connection B and verify it waits on lock until Tx A commits.
            var cancelTask = store.CancelScheduled("interleave-1");

            await WaitUntilAsync(async () =>
            {
                var waits = await db.QueryScalarAsync<int>("""
                    SELECT COUNT(*)
                    FROM sys.dm_exec_requests
                    WHERE database_id = DB_ID()
                      AND blocking_session_id > 0
                      AND wait_type LIKE N'LCK_%';
                    """);
                return waits >= 1;
            });

            Assert.False(cancelTask.IsCompleted);

            await txA.CommitAsync();
            var cancelResult = await cancelTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.False(cancelResult);
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'interleave-1';"));

        // --- Interleaving 2: Cancel holds lock in tx A before commit -> Claim with READPAST skips and does not see row ---
        await InsertRowAsync(db.ConnectionString, "interleave-2", OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: -10);

        await using (var connCancel = new SqlConnection(db.ConnectionString))
        {
            await connCancel.OpenAsync();
            await using var txCancel = (SqlTransaction)await connCancel.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await using (var cmdCancel = connCancel.CreateCommand())
            {
                cmdCancel.Transaction = txCancel;
                cmdCancel.CommandText = SqlServerOutboxStore.BuildCancelScheduledSql("messaging");
                cmdCancel.Parameters.Add("@id", SqlDbType.NVarChar, 128).Value = "interleave-2";
                Assert.Equal(1, await cmdCancel.ExecuteNonQueryAsync());
            }

            // Claim must not see the row while Cancel holds X lock (READPAST skips it).
            var claimedWhileLocked = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
            Assert.Empty(claimedWhileLocked);

            await txCancel.CommitAsync();
        }

        Assert.Empty(await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'interleave-2';"));
    }

    [Fact]
    public async Task CancelScheduled_Stress50_Barrier_ExactlyOneOutcome()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        for (var round = 0; round < 50; round++)
        {
            var msgId = $"stress-race-{round}";
            await InsertRowAsync(db.ConnectionString, msgId, OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: -10);

            using var barrier = new Barrier(2);
            var claimTask = Task.Run(async () =>
            {
                Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
                return await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
            });

            var cancelTask = Task.Run(async () =>
            {
                Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
                return await store.CancelScheduled(msgId);
            });

            var claimed = await claimTask.WaitAsync(TimeSpan.FromSeconds(20));
            var cancelled = await cancelTask.WaitAsync(TimeSpan.FromSeconds(20));

            if (cancelled)
            {
                Assert.Empty(claimed);
            }
            else
            {
                var item = Assert.Single(claimed);
                Assert.Equal(msgId, item.Envelope.MessageId);
                Assert.True(await store.MarkPublished(item.DeliveryId, item.LeaseToken));
            }
        }
    }

    [Fact]
    public async Task CancelAndCleanup_MultiReplica_DeadlockRetried_NoUnhandled()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        const int replicas = 3;
        const int rounds = 200;

        // Phase 1 (deterministic oracle): force a real SQL 1205 on a replica's CancelScheduled and prove it is retried.
        // A DEADLOCK_PRIORITY HIGH session X-locks OutboxMessages (TABLOCKX); CancelScheduled takes its UPDLOCK/HOLDLOCK probe locks on
        // OutboxDeliveries and blocks on the message row; the winner then requests TABLOCKX on OutboxDeliveries -> cycle -> the store is the victim.
        await using (var seedConn = new SqlConnection(db.ConnectionString))
        {
            await seedConn.OpenAsync();
            await InsertRowInConnectionAsync(seedConn, "multi-deadlock-target", OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: 3600);
        }

        var deadlockStore = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var deadlocksBefore = await SqlDeadlockHarness.GetDeadlockCountAsync(db.ConnectionString);
        bool forcedCancelResult;
        await using (var winner = await SqlDeadlockHarness.WinnerSession.BeginAsync(
            SqlDeadlockHarness.Unpooled(db.ConnectionString),
            "SELECT COUNT(*) FROM [messaging].[OutboxMessages] WITH (TABLOCKX, HOLDLOCK);",
            CancellationToken.None))
        {
            var cancelTask = deadlockStore.CancelScheduled("multi-deadlock-target");
            await winner.WaitUntilAnotherSessionIsBlockedAsync();
            await winner.ExecuteAsync("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WITH (TABLOCKX, HOLDLOCK);");
            await winner.CommitAsync();
            forcedCancelResult = await cancelTask.WaitAsync(TimeSpan.FromSeconds(60));
        }

        Assert.True(await SqlDeadlockHarness.GetDeadlockCountAsync(db.ConnectionString) > deadlocksBefore, "A real SQL 1205 deadlock must have occurred.");
        Assert.True(deadlockStore.DeadlockRetryCount >= 1, "CancelScheduled must have retried at least one SQL 1205 deadlock.");
        Assert.True(forcedCancelResult, "CancelScheduled must succeed transparently after being chosen as deadlock victim.");
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'multi-deadlock-target';"));

        // Phase 2 (stress): concurrent replicas cancel/claim/cleanup; every outcome must be exact with zero unhandled exceptions.

        // Pre-seed mix of old published rows (for cleanup) and pending rows (for cancel/claim).
        var cancelIds = new ConcurrentQueue<string>();
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            for (var i = 0; i < rounds * replicas; i++)
            {
                var cancelMsg = $"multi-cancel-{i}";
                cancelIds.Enqueue(cancelMsg);
                await InsertRowInConnectionAsync(conn, cancelMsg, OutboxDeliveryStatus.Pending, nextAttemptOffsetSec: -10);
                await InsertRowInConnectionAsync(conn, $"multi-pub-{i}", OutboxDeliveryStatus.Published, publishedOffsetSec: -7200);
            }
        }

        var stores = Enumerable.Range(0, replicas)
            .Select(_ => (
                Outbox: new SqlServerOutboxStore(db.ConnectionString, "messaging"),
                Cleanup: new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging")))
            .ToArray();

        var cancelled = new ConcurrentBag<string>();
        var claimedMessageIds = new ConcurrentBag<string>();
        var cleanupDeleted = 0;

        using var barrier = new Barrier(replicas);
        var tasks = stores.Select(replica => Task.Run(async () =>
        {
            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(15)));

            for (var r = 0; r < rounds; r++)
            {
                if (cancelIds.TryDequeue(out var msgId) && await replica.Outbox.CancelScheduled(msgId))
                {
                    cancelled.Add(msgId);
                }

                foreach (var item in await replica.Outbox.Claim(5, TimeSpan.FromMinutes(5), ["mem"]))
                {
                    claimedMessageIds.Add(item.Envelope.MessageId);
                }

                Interlocked.Add(ref cleanupDeleted, await replica.Cleanup.DeletePublishedOlderThan(TimeSpan.FromHours(1), 5));
            }
        }));

        // Zero unhandled exceptions (any 1205 deadlock must be retried transparently).
        await Task.WhenAll(tasks);

        // Exact outcome: every pending row is either cancelled (row gone) or claimed (row remains Leased), never both, never lost.
        const int total = rounds * replicas;
        Assert.Equal(cancelled.Count, cancelled.Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(claimedMessageIds.Count, claimedMessageIds.Distinct(StringComparer.Ordinal).Count());
        Assert.Empty(cancelled.Intersect(claimedMessageIds, StringComparer.Ordinal));
        Assert.Equal(total, cancelled.Count + claimedMessageIds.Count);
        Assert.Equal(total - cancelled.Count, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE N'multi-cancel-%';"));
        Assert.Equal(claimedMessageIds.Count, await db.QueryScalarAsync<int>(
            $"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] d JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId WHERE m.MessageId LIKE N'multi-cancel-%' AND d.Status = {(byte)OutboxDeliveryStatus.Leased};"));

        // Cleanup removed exactly the old published rows across replicas (no double counting).
        Assert.Equal(total, Volatile.Read(ref cleanupDeleted));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE N'multi-pub-%';"));
    }

    [Fact]
    public async Task Privacy_Sentinel_NotIn_OutboxLastError_ViaAdmin()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

        var opts = new OutboxPublishOptions
        {
            MessageId = "privacy-outbox-1",
            TenantId = Sentinel,
            PartitionKey = Sentinel,
        };
        opts.Headers["x-secret"] = Sentinel;
        await outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), Sentinel, 99m), opts);
        await ordersDb.SaveChangesAsync();

        var store = sp.GetRequiredService<IOutboxStore>();
        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(logCapture));

        var dispatcher = new OutboxDispatcher(
            store,
            new FailingEnvelopePublisher(() => throw new MessagingException($"failure containing {Sentinel}")),
            sp.GetRequiredService<IMessagingTopology>(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxAttempts = 1 }),
            loggerFactory.CreateLogger<OutboxDispatcher>());

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, processed);

        var dlq = await admin.GetDeadLettered(10);
        var entry = Assert.Single(dlq);
        Assert.Equal("privacy-outbox-1", entry.MessageId);
        Assert.DoesNotContain(Sentinel, entry.LastError ?? string.Empty, StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, entry.ToString(), StringComparison.Ordinal);
        foreach (var line in logCapture.Messages)
        {
            Assert.DoesNotContain(Sentinel, line, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Dispatcher_Telemetry_OutboxSpanLinksOriginalTrace()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var activities = new ConcurrentQueue<Activity>();
        using var persistenceTelemetry = new OutboxDispatcherTelemetry();
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => ReferenceEquals(s, persistenceTelemetry.Source),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => activities.Enqueue(a),
        };
        ActivitySource.AddActivityListener(listener);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();

        ActivityTraceId originalTraceId;
        ActivitySpanId originalSpanId;
        using (var root = new Activity("http-request").SetIdFormat(ActivityIdFormat.W3C).Start())
        {
            originalTraceId = root.TraceId;
            originalSpanId = root.SpanId;

            await using var scope = sp.CreateAsyncScope();
            var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

            await outbox.EnqueueAsync(
                new OrderCreatedEvent(Guid.NewGuid(), "ORD-TRACE-1", 10m),
                new OutboxPublishOptions { MessageId = "trace-link-msg-1", TenantId = Sentinel });
            await ordersDb.SaveChangesAsync();
        }

        var dispatcher = new OutboxDispatcher(
            sp.GetRequiredService<IOutboxStore>(),
            new ConfirmingEnvelopePublisher(),
            sp.GetRequiredService<IMessagingTopology>(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions()),
            contractRegistry: sp.GetRequiredService<IMessageContractRegistry>(),
            telemetry: persistenceTelemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(1, processed);

        var dispatchSpan = Assert.Single(activities);
        Assert.Equal("outbox dispatch mem", dispatchSpan.DisplayName);
        Assert.Equal(ActivityKind.Producer, dispatchSpan.Kind);
        Assert.NotEqual(originalTraceId, dispatchSpan.TraceId);

        var link = Assert.Single(dispatchSpan.Links);
        Assert.Equal(originalTraceId, link.Context.TraceId);
        Assert.Equal(originalSpanId, link.Context.SpanId);
        Assert.Equal("trace-link-msg-1", dispatchSpan.GetTagItem("messaging.message.id"));
        Assert.Equal("dispatch", dispatchSpan.GetTagItem("messaging.operation.name"));
        Assert.DoesNotContain(dispatchSpan.TagObjects, t => (t.Value?.ToString() ?? string.Empty).Contains(Sentinel, StringComparison.Ordinal));
    }

    private static async Task<Guid> InsertRowAsync(
        string connectionString,
        string messageId,
        OutboxDeliveryStatus status,
        int nextAttemptOffsetSec = 0,
        int? deadLetterOffsetSec = null,
        int? publishedOffsetSec = null,
        int attemptCount = 0,
        string? lastError = null)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        return await InsertRowInConnectionAsync(conn, messageId, status, nextAttemptOffsetSec, deadLetterOffsetSec, publishedOffsetSec, attemptCount, lastError);
    }

    private static async Task<Guid> InsertRowInConnectionAsync(
        SqlConnection conn,
        string messageId,
        OutboxDeliveryStatus status,
        int nextAttemptOffsetSec = 0,
        int? deadLetterOffsetSec = null,
        int? publishedOffsetSec = null,
        int attemptCount = 0,
        string? lastError = null)
    {
        var msgId = Guid.NewGuid();
        var delId = Guid.NewGuid();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                (@msgId, @messageId, N'orders.order-created', 1, N'application/json', N'{}', N'{}', DATEADD(minute, -10, SYSUTCDATETIME()));

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, NextAttemptAtUtc, LeaseToken, LeaseUntilUtc, PublishedAtUtc, DeadLetteredAtUtc, LastError)
            VALUES
                (@delId, @msgId, N'mem', N'publish:orders.order-created/v1', @status, @attempts,
                 DATEADD(second, @nextSec, SYSUTCDATETIME()),
                 CASE WHEN @status = 1 THEN NEWID() ELSE NULL END,
                 CASE WHEN @status = 1 THEN DATEADD(minute, 5, SYSUTCDATETIME()) ELSE NULL END,
                 CASE WHEN @pubSec IS NULL THEN NULL ELSE DATEADD(second, @pubSec, SYSUTCDATETIME()) END,
                 CASE WHEN @dlqSec IS NULL THEN NULL ELSE DATEADD(second, @dlqSec, SYSUTCDATETIME()) END,
                 @err);
            """;
        cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
        cmd.Parameters.Add("@delId", SqlDbType.UniqueIdentifier).Value = delId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@status", SqlDbType.TinyInt).Value = (byte)status;
        cmd.Parameters.Add("@attempts", SqlDbType.Int).Value = attemptCount;
        cmd.Parameters.Add("@nextSec", SqlDbType.Int).Value = nextAttemptOffsetSec;
        cmd.Parameters.Add("@pubSec", SqlDbType.Int).Value = publishedOffsetSec.HasValue ? publishedOffsetSec.Value : DBNull.Value;
        cmd.Parameters.Add("@dlqSec", SqlDbType.Int).Value = deadLetterOffsetSec.HasValue ? deadLetterOffsetSec.Value : DBNull.Value;
        cmd.Parameters.Add("@err", SqlDbType.NVarChar, 4000).Value = (object?)lastError ?? DBNull.Value;
        await cmd.ExecuteNonQueryAsync();
        return delId;
    }

    private static async Task BulkSeedDeliveriesAsync(string connectionString, int totalRows)
    {
        var msgTable = new DataTable();
        msgTable.Columns.Add("Id", typeof(Guid));
        msgTable.Columns.Add("MessageId", typeof(string));
        msgTable.Columns.Add("MessageType", typeof(string));
        msgTable.Columns.Add("SchemaVersion", typeof(int));
        msgTable.Columns.Add("ContentType", typeof(string));
        msgTable.Columns.Add("Payload", typeof(string));
        msgTable.Columns.Add("Headers", typeof(string));
        msgTable.Columns.Add("CreatedAtUtc", typeof(DateTime));

        var delTable = new DataTable();
        delTable.Columns.Add("Id", typeof(Guid));
        delTable.Columns.Add("OutboxMessageId", typeof(Guid));
        delTable.Columns.Add("TransportName", typeof(string));
        delTable.Columns.Add("Destination", typeof(string));
        delTable.Columns.Add("Status", typeof(byte));
        delTable.Columns.Add("AttemptCount", typeof(int));
        delTable.Columns.Add("NextAttemptAtUtc", typeof(DateTime));
        delTable.Columns.Add("CreatedAtUtc", typeof(DateTime));
        delTable.Columns.Add("PublishedAtUtc", typeof(DateTime));
        delTable.Columns.Add("DeadLetteredAtUtc", typeof(DateTime));

        var now = DateTime.UtcNow;
        for (var i = 0; i < totalRows; i++)
        {
            var msgId = Guid.NewGuid();
            var delId = Guid.NewGuid();
            byte status = i switch
            {
                < 35_000 => 0,
                < 40_000 => 1,
                < 45_000 => 2,
                _ => 3,
            };

            var nextAttempt = status == 0 ? now.AddSeconds(-60) : now.AddMinutes(5);
            object pub = status == 2 ? now.AddMinutes(-5) : DBNull.Value;
            object dlq = status == 3 ? now.AddMinutes(-5) : DBNull.Value;

            msgTable.Rows.Add(msgId, $"plan-{i}-{msgId:N}", "orders.order-created", 1, "application/json", "{}", "{}", now.AddMinutes(-10));
            delTable.Rows.Add(delId, msgId, "mem", "publish:orders.order-created/v1", status, 0, nextAttempt, now.AddMinutes(-10), pub, dlq);
        }

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();

        using (var bulkMsg = new SqlBulkCopy(conn))
        {
            bulkMsg.DestinationTableName = "[messaging].[OutboxMessages]";
            bulkMsg.BatchSize = 10_000;
            bulkMsg.BulkCopyTimeout = 120;
            foreach (DataColumn c in msgTable.Columns)
            {
                bulkMsg.ColumnMappings.Add(c.ColumnName, c.ColumnName);
            }

            await bulkMsg.WriteToServerAsync(msgTable);
        }

        using (var bulkDel = new SqlBulkCopy(conn))
        {
            bulkDel.DestinationTableName = "[messaging].[OutboxDeliveries]";
            bulkDel.BatchSize = 10_000;
            bulkDel.BulkCopyTimeout = 120;
            foreach (DataColumn c in delTable.Columns)
            {
                bulkDel.ColumnMappings.Add(c.ColumnName, c.ColumnName);
            }

            await bulkDel.WriteToServerAsync(delTable);
        }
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

    private sealed class FailingEnvelopePublisher(Func<TransportPublishResult> fail) : ITransportEnvelopePublisher
    {
        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(fail());
        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(fail());
    }

    private sealed class ConfirmingEnvelopePublisher : ITransportEnvelopePublisher
    {
        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));
        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));
    }

    private sealed class StartedBusState : IMessageBusState
    {
        public bool IsStarted => true;
        public Task WhenStarted(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportCapabilities GetTransportCapabilities(string transportName) =>
            new TransportCapabilities { PublisherConfirms = true, MessagingSystem = "aster_test" };
    }
}

file static class AdminAssertExtensions
{
    public static async Task ThrowsNullOrOutOfRangeAsync(this IOutboxAdmin admin)
    {
        await Assert.ThrowsAsync<ArgumentNullException>(() => admin.Replay(null!));
        var tooMany = Enumerable.Range(0, 1001).Select(_ => Guid.NewGuid()).ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Replay(tooMany));
    }
}
