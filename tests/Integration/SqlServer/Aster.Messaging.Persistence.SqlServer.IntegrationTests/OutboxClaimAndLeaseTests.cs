using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Transactions;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class OutboxClaimAndLeaseTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Claim_Concurrent8Dispatchers_NoSharedLiveLease()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        const int workerCount = 8;
        const int totalRows = 240;
        await SeedDeliveriesAsync(db.ConnectionString, totalRows, "mem");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var claimedByAll = new ConcurrentBag<(Guid DeliveryId, Guid LeaseToken)>();
        var claimIntervals = new ConcurrentBag<(int WorkerId, int CallIndex, long StartTicks, long EndTicks, int ClaimedCount)>();
        using var startBarrier = new Barrier(workerCount);

        var tasks = Enumerable.Range(0, workerCount).Select(workerId => Task.Run(async () =>
        {
            // Synchronize all 8 worker threads so their initial Claim calls overlap on SQL Server.
            Assert.True(startBarrier.SignalAndWait(TimeSpan.FromSeconds(15)));

            var callIndex = 0;
            while (true)
            {
                var startTicks = Stopwatch.GetTimestamp();
                var batch = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
                var endTicks = Stopwatch.GetTimestamp();
                claimIntervals.Add((workerId, callIndex, startTicks, endTicks, batch.Count));
                callIndex++;

                if (batch.Count == 0)
                {
                    break;
                }

                foreach (var d in batch)
                {
                    claimedByAll.Add((d.DeliveryId, d.LeaseToken));
                }
            }
        }));

        await Task.WhenAll(tasks);

        Assert.Equal(totalRows, claimedByAll.Count);
        Assert.Equal(totalRows, claimedByAll.Select(x => x.DeliveryId).Distinct().Count());
        Assert.Equal(totalRows, claimedByAll.Select(x => x.LeaseToken).Distinct().Count());

        // Verify genuine temporal overlap between different workers AFTER the initial barrier-synchronized round.
        var subsequentClaims = claimIntervals
            .Where(x => x.CallIndex >= 1 && x.ClaimedCount > 0)
            .ToArray();
        var hasSubsequentOverlap = false;
        for (var i = 0; i < subsequentClaims.Length && !hasSubsequentOverlap; i++)
        {
            for (var j = i + 1; j < subsequentClaims.Length; j++)
            {
                var a = subsequentClaims[i];
                var b = subsequentClaims[j];
                if (a.WorkerId != b.WorkerId && a.StartTicks < b.EndTicks && b.StartTicks < a.EndTicks)
                {
                    hasSubsequentOverlap = true;
                    break;
                }
            }
        }

        Assert.True(hasSubsequentOverlap, "Expected at least one pair of temporally overlapping Claim calls from distinct workers beyond the first call.");

        // Assert every claimed lease is still live and was claimed exactly once (no reclaim after expiry).
        var liveLeasedCount = await db.QueryScalarAsync<int>("""
            SELECT COUNT(*)
            FROM [messaging].[OutboxDeliveries]
            WHERE Status = 1
              AND LeaseUntilUtc > SYSUTCDATETIME()
              AND AttemptCount = 1;
            """);
        Assert.Equal(totalRows, liveLeasedCount);
    }

    [Fact]
    public async Task Claim_LiveLease_NotReclaimed()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await SeedDeliveriesAsync(db.ConnectionString, 5, "mem");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var first = await store.Claim(5, TimeSpan.FromMinutes(5), ["mem"]);
        Assert.Equal(5, first.Count);

        var second = await store.Claim(5, TimeSpan.FromMinutes(5), ["mem"]);
        Assert.Empty(second);
    }

    [Fact]
    public async Task Claim_ExpiredLease_Reclaimed_AttemptIncremented()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await SeedDeliveriesAsync(db.ConnectionString, 1, "mem");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var first = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]));
        Assert.Equal(1, first.AttemptCount);

        // Expire lease directly in SQL (no Task.Delay oracle).
        await db.ExpireLeaseAsync(first.DeliveryId);

        var second = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]));
        Assert.Equal(first.DeliveryId, second.DeliveryId);
        Assert.Equal(2, second.AttemptCount);
        Assert.NotEqual(first.LeaseToken, second.LeaseToken);
    }

    [Fact]
    public async Task Claim_FiltersByTransportName()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await SeedDeliveriesAsync(db.ConnectionString, 3, "rabbit");
        await SeedDeliveriesAsync(db.ConnectionString, 4, "kafka");
        await SeedDeliveriesAsync(db.ConnectionString, 2, "azure");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var claimed = await store.Claim(50, TimeSpan.FromMinutes(5), ["rabbit", "azure"]);

        Assert.Equal(5, claimed.Count);
        Assert.All(claimed, c => Assert.Contains(c.TransportName, new[] { "rabbit", "azure" }));

        var remainingKafkaPending = await db.QueryScalarAsync<int>(
            "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE TransportName = 'kafka' AND Status = 0;");
        Assert.Equal(4, remainingKafkaPending);
    }

    [Fact]
    public async Task Claim_TokensUniquePerRow()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await SeedDeliveriesAsync(db.ConnectionString, 25, "mem");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var batch = await store.Claim(25, TimeSpan.FromMinutes(5), ["mem"]);

        Assert.Equal(25, batch.Count);
        Assert.All(batch, d => Assert.NotEqual(Guid.Empty, d.LeaseToken));
        Assert.Equal(25, batch.Select(d => d.LeaseToken).Distinct().Count());
    }

    [Fact]
    public async Task StaleLease_AllCompletions_ReturnFalse()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await SeedDeliveriesAsync(db.ConnectionString, 1, "mem");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var first = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]));

        await db.ExpireLeaseAsync(first.DeliveryId);
        var second = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]));
        Assert.NotEqual(first.LeaseToken, second.LeaseToken);

        // All completion operations using the stale lease token must return false.
        Assert.False(await store.MarkPublished(first.DeliveryId, first.LeaseToken));
        Assert.False(await store.Reschedule(first.DeliveryId, first.LeaseToken, TimeSpan.FromSeconds(5), "stale-err"));
        Assert.False(await store.MarkDeadLettered(first.DeliveryId, first.LeaseToken, "stale-dlq"));
        Assert.False(await store.ReleaseLease(first.DeliveryId, first.LeaseToken));

        // The second worker's active lease must remain intact and completable.
        Assert.True(await store.MarkPublished(second.DeliveryId, second.LeaseToken));
        var status = await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{second.DeliveryId}';");
        Assert.Equal((byte)OutboxDeliveryStatus.Published, status);
    }

    [Fact]
    public async Task Claim_RcsiEnabled_StillCorrect()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: true);

        var isRcsi = await db.QueryScalarAsync<bool>(
            $"SELECT is_read_committed_snapshot_on FROM sys.databases WHERE name = N'{db.DatabaseName}';");
        Assert.True(isRcsi);

        const int totalRows = 120;
        await SeedDeliveriesAsync(db.ConnectionString, totalRows, "mem");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var claimed = new ConcurrentBag<Guid>();

        var workers = Enumerable.Range(0, 8).Select(async _ =>
        {
            while (true)
            {
                var batch = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
                if (batch.Count == 0)
                {
                    break;
                }

                foreach (var d in batch)
                {
                    claimed.Add(d.DeliveryId);
                }
            }
        });

        await Task.WhenAll(workers);

        Assert.Equal(totalRows, claimed.Count);
        Assert.Equal(totalRows, claimed.Distinct().Count());
    }

    [Fact]
    public async Task Claim_Backlog100k_NoObjectLevelLocks()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Bulk-insert 100,000 pending deliveries using SqlBulkCopy for fast deterministic setup.
        const int totalRows = 100_000;
        await BulkSeed100kAsync(db.ConnectionString, totalRows, "mem");

        // Capture actual query plan for Claim to diagnose any table scan / lock escalation.
        var planLines = new List<string>();
        await using (var planConn = new SqlConnection(db.ConnectionString))
        {
            await planConn.OpenAsync();
            await using (var onCmd = planConn.CreateCommand())
            {
                onCmd.CommandText = "SET SHOWPLAN_TEXT ON;";
                await onCmd.ExecuteNonQueryAsync();
            }

            await using (var planCmd = planConn.CreateCommand())
            {
                planCmd.CommandText = """
                    DECLARE @now datetime2(7) = SYSUTCDATETIME();
                    DECLARE @leaseUntil datetime2(7) = DATEADD(second, @leaseSec, DATEADD(millisecond, @leaseMs, @now));
                    DECLARE @claimed TABLE (
                        Id uniqueidentifier NOT NULL,
                        LeaseToken uniqueidentifier NOT NULL,
                        AttemptCount int NOT NULL,
                        TransportName nvarchar(128) NOT NULL,
                        Destination nvarchar(512) NOT NULL,
                        RoutingKey nvarchar(256) NULL,
                        OutboxMessageId uniqueidentifier NOT NULL,
                        NextAttemptAtUtc datetime2(7) NOT NULL,
                        CreatedAtUtc datetime2(7) NOT NULL
                    );
                    WITH c AS (
                        SELECT TOP (@batch)
                            d.Id, d.Status, d.LeaseToken, d.LeaseUntilUtc, d.NextAttemptAtUtc, d.CreatedAtUtc, d.AttemptCount,
                            d.TransportName, d.Destination, d.RoutingKey, d.OutboxMessageId
                        FROM [messaging].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Claim), UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK)
                        WHERE d.Status < 2
                          AND d.NextAttemptAtUtc <= @now
                          AND d.TransportName IN (@t0)
                        ORDER BY d.NextAttemptAtUtc, d.CreatedAtUtc
                    )
                    UPDATE c
                    SET Status = 1, LeaseToken = NEWID(), LeaseUntilUtc = @leaseUntil, NextAttemptAtUtc = @leaseUntil, AttemptCount = AttemptCount + 1
                    OUTPUT inserted.Id, inserted.LeaseToken, inserted.AttemptCount, inserted.TransportName, inserted.Destination, inserted.RoutingKey, inserted.OutboxMessageId, deleted.NextAttemptAtUtc, inserted.CreatedAtUtc
                    INTO @claimed (Id, LeaseToken, AttemptCount, TransportName, Destination, RoutingKey, OutboxMessageId, NextAttemptAtUtc, CreatedAtUtc);
                    """;
                planCmd.Parameters.Add("@batch", SqlDbType.Int).Value = 50;
                planCmd.Parameters.Add("@leaseSec", SqlDbType.Int).Value = 300;
                planCmd.Parameters.Add("@leaseMs", SqlDbType.Int).Value = 0;
                planCmd.Parameters.Add("@t0", SqlDbType.NVarChar, 128).Value = "mem";
                await using var reader = await planCmd.ExecuteReaderAsync();
                do
                {
                    while (await reader.ReadAsync())
                    {
                        planLines.Add(reader.GetString(0));
                    }
                }
                while (await reader.NextResultAsync());
            }
        }

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var objectLocksObserved = new ConcurrentBag<string>();
        using var monitorCts = new CancellationTokenSource();

        // Concurrently sample sys.dm_tran_locks while 8 workers claim from the 100k backlog.
        var monitorTask = Task.Run(async () =>
        {
            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync(monitorCts.Token);
            while (!monitorCts.IsCancellationRequested)
            {
                try
                {
                    await using var cmd = conn.CreateCommand();
                    // Only the table's data lock (empty resource_subtype) matters: an OBJECT X data lock means
                    // lock escalation / table lock. Sub-resource OBJECT locks such as UPDSTATS (taken by
                    // auto-update-statistics after the bulk seed) never block row access and are excluded.
                    cmd.CommandText = """
                        SELECT l.request_mode, l.request_status, l.request_session_id,
                               ISNULL(r.command, 'IDLE'), l.resource_subtype
                        FROM sys.dm_tran_locks l
                        LEFT JOIN sys.dm_exec_requests r ON r.session_id = l.request_session_id
                        WHERE l.resource_database_id = DB_ID()
                          AND l.resource_type = 'OBJECT'
                          AND l.resource_associated_entity_id = OBJECT_ID(N'[messaging].[OutboxDeliveries]')
                          AND l.request_mode IN ('X', 'SIX')
                          AND l.resource_subtype = '';
                        """;
                    await using var reader = await cmd.ExecuteReaderAsync(monitorCts.Token);
                    while (await reader.ReadAsync(monitorCts.Token))
                    {
                        objectLocksObserved.Add($"{reader.GetString(0)}:{reader.GetString(1)} spid={reader.GetInt32(2)} cmd={reader.GetString(3)} subtype='{reader.GetString(4)}'");
                    }

                    await Task.Delay(5, monitorCts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });

        var claimedIds = new ConcurrentBag<Guid>();
        var workers = Enumerable.Range(0, 8).Select(async _ =>
        {
            for (var round = 0; round < 20; round++)
            {
                var batch = await store.Claim(50, TimeSpan.FromMinutes(5), ["mem"]);
                foreach (var d in batch)
                {
                    claimedIds.Add(d.DeliveryId);
                }
            }
        });

        await Task.WhenAll(workers);
        await monitorCts.CancelAsync();
        await monitorTask;

        // 8 workers * 20 rounds * 50 batch = 8,000 unique deliveries claimed with zero overlap and zero OBJECT-level locks.
        Assert.Equal(8_000, claimedIds.Count);
        Assert.Equal(8_000, claimedIds.Distinct().Count());
        Assert.True(objectLocksObserved.IsEmpty, $"Observed OBJECT X locks: {string.Join(", ", objectLocksObserved.Distinct())}\nPLAN:\n{string.Join("\n", planLines)}");
    }

    [Fact]
    public async Task Claim_OrdersByNextAttemptThenCreated()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var t0 = new DateTime(2025, 1, 1, 10, 0, 0, DateTimeKind.Utc);
        var idC = await InsertSingleDeliveryAsync(db.ConnectionString, "mem", "m-c", t0.AddSeconds(10), t0.AddSeconds(1));
        var idB = await InsertSingleDeliveryAsync(db.ConnectionString, "mem", "m-b", t0.AddSeconds(5), t0.AddSeconds(20));
        var idA = await InsertSingleDeliveryAsync(db.ConnectionString, "mem", "m-a", t0.AddSeconds(5), t0.AddSeconds(10));

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var batch = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);

        Assert.Equal(3, batch.Count);
        Assert.Equal([idA, idB, idC], batch.Select(b => b.DeliveryId).ToArray());
    }

    [Fact]
    public async Task Store_EnlistFalse_AmbientTransactionScopeRollbackDoesNotRevertClaimOrMarkPublished()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await SeedDeliveriesAsync(db.ConnectionString, 1, "mem");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");

        // 1. Claim inside an ambient TransactionScope that is NOT completed (rolled back on Dispose).
        ClaimedOutboxDelivery claimed;
        using (var scope = new TransactionScope(TransactionScopeOption.Required, TransactionScopeAsyncFlowOption.Enabled))
        {
            var batch = await store.Claim(1, TimeSpan.FromMinutes(5), ["mem"]);
            claimed = Assert.Single(batch);
            // Deliberately do not call scope.Complete().
        }

        var statusAfterClaimRollback = await db.QueryScalarAsync<byte>(
            $"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{claimed.DeliveryId}';");
        var leaseAfterClaimRollback = await db.QueryScalarAsync<Guid>(
            $"SELECT LeaseToken FROM [messaging].[OutboxDeliveries] WHERE Id = '{claimed.DeliveryId}';");
        Assert.Equal((byte)OutboxDeliveryStatus.Leased, statusAfterClaimRollback);
        Assert.Equal(claimed.LeaseToken, leaseAfterClaimRollback);

        // 2. MarkPublished inside an ambient TransactionScope that is NOT completed (rolled back on Dispose).
        using (var scope = new TransactionScope(TransactionScopeOption.Required, TransactionScopeAsyncFlowOption.Enabled))
        {
            var marked = await store.MarkPublished(claimed.DeliveryId, claimed.LeaseToken);
            Assert.True(marked);
            // Deliberately do not call scope.Complete().
        }

        var statusAfterMarkRollback = await db.QueryScalarAsync<byte>(
            $"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{claimed.DeliveryId}';");
        Assert.Equal((byte)OutboxDeliveryStatus.Published, statusAfterMarkRollback);
    }

    private static async Task SeedDeliveriesAsync(string connectionString, int count, string transportName)
    {
        var opts = new DbContextOptionsBuilder<OrdersDbContext>().UseSqlServer(connectionString).Options;
        await using var ctx = new OrdersDbContext(opts);

        for (var i = 0; i < count; i++)
        {
            var msgId = Guid.NewGuid();
            var msg = new OutboxMessage
            {
                Id = msgId,
                MessageId = $"seed-{transportName}-{Guid.NewGuid():N}",
                MessageType = "orders.order-created",
                SchemaVersion = 1,
                ContentType = "application/json",
                Payload = """{"orderId":"00000000-0000-0000-0000-000000000001","orderNumber":"ORD","amount":1}""",
                Headers = "{}",
                CreatedAtUtc = DateTime.UtcNow,
            };
            msg.Deliveries.Add(new OutboxDelivery
            {
                Id = Guid.NewGuid(),
                OutboxMessageId = msgId,
                TransportName = transportName,
                Destination = "publish:orders.order-created/v1",
                Status = OutboxDeliveryStatus.Pending,
                AttemptCount = 0,
            });
            ctx.Add(msg);
        }

        await ctx.SaveChangesAsync();
    }

    private static async Task<Guid> InsertSingleDeliveryAsync(
        string connectionString,
        string transportName,
        string messageId,
        DateTime nextAttemptAtUtc,
        DateTime createdAtUtc)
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
                (@msgId, @messageId, N'orders.order-created', 1, N'application/json', N'{}', N'{}', @created);

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, NextAttemptAtUtc, CreatedAtUtc)
            VALUES
                (@delId, @msgId, @transport, N'publish:orders.order-created/v1', 0, 0, @nextAttempt, @created);
            """;
        cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
        cmd.Parameters.Add("@delId", SqlDbType.UniqueIdentifier).Value = delId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@transport", SqlDbType.NVarChar, 128).Value = transportName;
        cmd.Parameters.Add("@nextAttempt", SqlDbType.DateTime2).Value = nextAttemptAtUtc;
        cmd.Parameters.Add("@created", SqlDbType.DateTime2).Value = createdAtUtc;
        await cmd.ExecuteNonQueryAsync();
        return delId;
    }

    private static async Task BulkSeed100kAsync(string connectionString, int count, string transportName)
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

        var baseTime = DateTime.UtcNow.AddHours(-1);
        for (var i = 0; i < count; i++)
        {
            var msgId = Guid.NewGuid();
            var delId = Guid.NewGuid();
            var ts = baseTime.AddMilliseconds(i % 10000);
            msgTable.Rows.Add(msgId, $"bulk-{i}-{msgId:N}", "orders.order-created", 1, "application/json", "{}", "{}", ts);
            delTable.Rows.Add(delId, msgId, transportName, "publish:orders.order-created/v1", (byte)0, 0, ts, ts);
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
}
