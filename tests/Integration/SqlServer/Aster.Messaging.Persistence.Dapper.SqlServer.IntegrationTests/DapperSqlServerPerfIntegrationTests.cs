using System.Diagnostics;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

namespace Aster.Messaging.Persistence.Dapper.SqlServer.IntegrationTests;

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerPerfIntegrationTests(
    DapperSqlServerContainerFixture fixture,
    ITestOutputHelper output)
{
    [AsterMessage("dapper.sql.perf-event", 1)]
    public sealed record PerfOrderEvent(Guid OrderId, string OrderNumber, decimal Amount);

    [AsterMessage("dapper.sql.claim-roundtrip", 2)]
    public sealed record ClaimRoundTripPayload(Guid CorrelationKey, string BodyText);

    [Fact]
    public async Task EnqueueSingle_200Calls_ReusesSingleQueryPlanInSqlServerPlanCache()
    {
        var uniqueSchema = $"p_{Guid.NewGuid():N}"[..16];
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true, schema: uniqueSchema);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PerfOrderEvent>();
            m.AddMessageContract<ClaimRoundTripPayload>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o =>
        {
            o.Schema = uniqueSchema;
            o.DefaultTransport = "mem";
        });
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        const int totalCalls = 200;
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            for (var i = 0; i < totalCalls; i++)
            {
                await using var tx = await conn.BeginTransactionAsync();
                await publisher.EnqueueAsync(
                    conn,
                    tx,
                    new PerfOrderEvent(Guid.NewGuid(), $"PLAN-{i:D4}", 10m + i),
                    new DapperOutboxPublishOptions { MessageId = $"plan-msg-{i:D4}" });
                await tx.CommitAsync();
            }
        }

        await using var inspectConn = new SqlConnection(db.ConnectionString);
        await inspectConn.OpenAsync();
        await using var cmd = inspectConn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(DISTINCT qs.plan_handle) AS DistinctPlans,
                   COUNT(*) AS StatsRows
            FROM sys.dm_exec_query_stats qs
            CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st
            WHERE st.text LIKE @schemaFilter ESCAPE N'\'
              AND st.text LIKE N'%OutboxDeliveries%'
              AND st.text NOT LIKE N'%sys.dm_exec_query_stats%'
              AND st.text NOT LIKE N'%CREATE TABLE%';
            """;
        cmd.Parameters.Add("@schemaFilter", System.Data.SqlDbType.NVarChar, 128).Value = $"%\\[{uniqueSchema}\\].\\[OutboxMessages\\]%";

        await using var reader = await cmd.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        var distinctPlans = reader.GetInt32(0);
        var statsRows = reader.GetInt32(1);

        output.WriteLine($"N={totalCalls} single enqueues ({uniqueSchema}): DistinctPlans={distinctPlans}, StatsRows={statsRows}");
        Assert.InRange(distinctPlans, 1, 3);
    }

    [Fact]
    public async Task EnqueueBatchAsync_RoundTrips_MultiRowAndBulk_For16_31_64_150()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        int[] sizes = [16, 31, 64, 150];
        var multiRowRoundTrips = new Dictionary<int, long>();
        var bulkRoundTrips = new Dictionary<int, long>();

        foreach (var useBulk in new[] { false, true })
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddMessageContract<PerfOrderEvent>();
            });
            services.AddAsterDapperSqlServer(db.ConnectionString, o =>
            {
                o.DefaultTransport = "mem";
                o.BulkInsertThreshold = useBulk ? 1 : 10_000;
            });
            await using var sp = services.BuildServiceProvider();
            var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

            // Warm up plan compilation / bulk metadata once on a fresh connection.
            await using (var warmConn = new SqlConnection(db.ConnectionString))
            {
                await warmConn.OpenAsync();
                await using var warmTx = await warmConn.BeginTransactionAsync();
                var warmBatch = CreateEvents(8, useBulk ? "warm-b" : "warm-m");
                await batchPublisher.EnqueueBatchAsync(warmConn, warmTx, warmBatch, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });
                await warmTx.CommitAsync();
            }

            foreach (var size in sizes)
            {
                var modeLabel = useBulk ? "bulk" : "multirow";
                var batch = CreateEvents(size, $"{modeLabel}-{size}");

                await using var conn = new SqlConnection(db.ConnectionString);
                await conn.OpenAsync();
                await using var tx = await conn.BeginTransactionAsync();

                conn.ResetStatistics();
                conn.StatisticsEnabled = true;
                var sw = Stopwatch.StartNew();
                await batchPublisher.EnqueueBatchAsync(conn, tx, batch, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });
                sw.Stop();
                var stats = conn.RetrieveStatistics();
                conn.StatisticsEnabled = false;

                var roundTrips = Convert.ToInt64(stats["ServerRoundtrips"], CultureInfo.InvariantCulture);
                await tx.CommitAsync();

                output.WriteLine($"mode={modeLabel}, size={size}, ServerRoundtrips={roundTrips}, elapsedMs={sw.Elapsed.TotalMilliseconds:F2}");

                if (useBulk)
                {
                    bulkRoundTrips[size] = roundTrips;
                }
                else
                {
                    multiRowRoundTrips[size] = roundTrips;
                }
            }
        }

        Assert.True(multiRowRoundTrips[16] <= 2, $"Expected multi-row batch of 16 to take <= 2 round trips, got {multiRowRoundTrips[16]}.");
        Assert.Equal(2, multiRowRoundTrips[31]);
        Assert.Equal(2, multiRowRoundTrips[64]);
        Assert.Equal(2, multiRowRoundTrips[150]);
        Assert.All(bulkRoundTrips.Values, rt => Assert.True(rt >= 2, $"Expected bulk copy round trips >= 2, got {rt}."));
    }

    [Fact]
    public async Task ClaimAsync_LargePayload_Headers_MissingMessageSentinel_And_RoundTripFieldEquality()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var fixedUtc = new DateTimeOffset(2026, 12, 8, 5, 0, 0, 123, TimeSpan.Zero);
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(new StaticTimeProvider(fixedUtc));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<ClaimRoundTripPayload>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var envelopeFactory = sp.GetRequiredService<IMessageEnvelopeFactory>();
        var outboxStore = sp.GetRequiredService<IOutboxStore>();

        // 1. Large (>64 KB) payload spanning multiple TDS packets, non-empty headers, and full optional fields via Activity
        var largeBody = new string('L', 68 * 1024);
        var largeEvent = new ClaimRoundTripPayload(Guid.NewGuid(), largeBody);
        var largeOpts = new DapperOutboxPublishOptions
        {
            MessageId = "claim-rt-large-1",
            CorrelationId = "corr-rt-1",
            CausationId = "caus-rt-1",
            TenantId = "tenant-rt-1",
            PartitionKey = "pk-rt-1",
            SendTo = "orders-queue",
        };
        largeOpts.Headers["x-trace-tag"] = "alpha";
        largeOpts.Headers["x-tenant-tier"] = "enterprise";

        MessageEnvelope expectedLargeEnvelope;
        using (var activity = new Activity("claim-roundtrip").SetIdFormat(ActivityIdFormat.W3C).Start())
        {
            expectedLargeEnvelope = envelopeFactory.Create(largeEvent, largeOpts);
            Assert.False(string.IsNullOrEmpty(expectedLargeEnvelope.TraceParent));

            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await publisher.EnqueueAsync(conn, tx, largeEvent, largeOpts);
            await tx.CommitAsync();
        }

        // 2. Orphaned delivery whose OutboxMessages row is missing (LEFT JOIN miss -> sentinel)
        var orphanDeliveryId = Guid.NewGuid();
        var orphanMessageId = Guid.NewGuid();
        await db.ExecuteSqlAsync("""
            ALTER TABLE [messaging].[OutboxDeliveries]
                NOCHECK CONSTRAINT [FK_OutboxDeliveries_OutboxMessages_OutboxMessageId];
            """);
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                INSERT INTO [messaging].[OutboxDeliveries]
                    (Id, OutboxMessageId, TransportName, Destination, RoutingKey, Status, AttemptCount, NextAttemptAtUtc, CreatedAtUtc)
                VALUES
                    (@id, @omid, N'mem', N'send:orders-queue', N'rk.orphan', 0, 2, DATEADD(second, 1, @baseUtc), DATEADD(second, 1, @baseUtc));
                """;
            cmd.Parameters.Add("@id", System.Data.SqlDbType.UniqueIdentifier).Value = orphanDeliveryId;
            cmd.Parameters.Add("@omid", System.Data.SqlDbType.UniqueIdentifier).Value = orphanMessageId;
            cmd.Parameters.Add("@baseUtc", System.Data.SqlDbType.DateTime2).Value = fixedUtc.UtcDateTime;
            await cmd.ExecuteNonQueryAsync();
        }

        // 3. Second large payload row AFTER the sentinel row (with null optional fields and empty headers) to verify row transition under SequentialAccess
        var secondBody = new string('M', 66 * 1024);
        var secondEvent = new ClaimRoundTripPayload(Guid.NewGuid(), secondBody);
        var secondOpts = new DapperOutboxPublishOptions { MessageId = "claim-rt-nulls-2" };
        var prevActivity = Activity.Current;
        Activity.Current = null;
        MessageEnvelope expectedSecondEnvelope;
        try
        {
            expectedSecondEnvelope = envelopeFactory.Create(secondEvent, secondOpts);
            Assert.Null(expectedSecondEnvelope.TraceParent);

            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await publisher.EnqueueAsync(conn, tx, secondEvent, secondOpts);
            await tx.CommitAsync();
        }
        finally
        {
            Activity.Current = prevActivity;
        }

        // Ensure deterministic claim order row 1 -> row 2 (orphan) -> row 3, all strictly in the past relative to SYSUTCDATETIME().
        await db.ExecuteSqlAsync($"""
            UPDATE d
            SET NextAttemptAtUtc = DATEADD(second, -30, SYSUTCDATETIME())
            FROM [messaging].[OutboxDeliveries] d
            INNER JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId
            WHERE m.MessageId = N'claim-rt-large-1';
            UPDATE [messaging].[OutboxDeliveries]
            SET NextAttemptAtUtc = DATEADD(second, -20, SYSUTCDATETIME())
            WHERE Id = '{orphanDeliveryId:D}';
            UPDATE d
            SET NextAttemptAtUtc = DATEADD(second, -10, SYSUTCDATETIME())
            FROM [messaging].[OutboxDeliveries] d
            INNER JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId
            WHERE m.MessageId = N'claim-rt-nulls-2';
            """);

        var claimed = await outboxStore.Claim(10, TimeSpan.FromMinutes(1), ["mem"]);
        Assert.Equal(3, claimed.Count);

        // Row 0: large payload + headers + round-trip field-by-field equality
        var first = claimed[0];
        Assert.NotEqual(Guid.Empty, first.DeliveryId);
        Assert.NotEqual(Guid.Empty, first.LeaseToken);
        Assert.Equal(1, first.AttemptCount);
        Assert.Equal("mem", first.TransportName);
        Assert.Equal("send:orders-queue", first.Destination);
        Assert.Null(first.RoutingKey);
        AssertEnvelopeEqual(expectedLargeEnvelope, first.Envelope);
        Assert.True(first.Envelope.Body.Length > 64 * 1024);

        // Row 1: missing OutboxMessages row -> sentinel
        var second = claimed[1];
        Assert.Equal(orphanDeliveryId, second.DeliveryId);
        Assert.NotEqual(Guid.Empty, second.LeaseToken);
        Assert.Equal(3, second.AttemptCount);
        Assert.Equal("mem", second.TransportName);
        Assert.Equal("send:orders-queue", second.Destination);
        Assert.Equal("rk.orphan", second.RoutingKey);
        Assert.Equal(string.Empty, second.Envelope.MessageId);
        Assert.Equal(string.Empty, second.Envelope.MessageType);
        Assert.Equal(0, second.Envelope.SchemaVersion);
        Assert.Equal(string.Empty, second.Envelope.ContentType);
        Assert.Equal(DateTimeOffset.UnixEpoch, second.Envelope.CreatedAtUtc);
        Assert.Null(second.Envelope.CorrelationId);
        Assert.Null(second.Envelope.CausationId);
        Assert.Null(second.Envelope.TraceParent);
        Assert.Null(second.Envelope.TenantId);
        Assert.Null(second.Envelope.PartitionKey);
        Assert.Empty(second.Envelope.Headers);
        Assert.True(second.Envelope.Body.IsEmpty);

        // Row 2: second large payload with null optional fields + empty headers after sentinel
        var third = claimed[2];
        Assert.Equal(1, third.AttemptCount);
        Assert.Equal("mem", third.TransportName);
        Assert.Equal("publish:dapper.sql.claim-roundtrip/v2", third.Destination);
        Assert.Null(third.RoutingKey);
        AssertEnvelopeEqual(expectedSecondEnvelope, third.Envelope);
        Assert.True(third.Envelope.Body.Length > 64 * 1024);
    }

    [Fact]
    public async Task ClaimAsync_AllocationRegressionGuard_BoundsSmallMediumAndLargePayloadAllocations()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PerfOrderEvent>();
            m.AddMessageContract<ClaimRoundTripPayload>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o =>
        {
            o.DefaultTransport = "mem";
            o.BulkInsertThreshold = 32;
        });
        await using var sp = services.BuildServiceProvider();

        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();

        // Measure small (~62 B), medium (2 KB), and large (64 KB) payload Claim batches to guard against non-sequential row buffering.
        const int trials = 3;
        var minSmall = await MeasureBatchSizeAsync("small-62B", 100, 0);
        var minMedium = await MeasureBatchSizeAsync("medium-2KB", 50, 2 * 1024);
        var minLarge = await MeasureBatchSizeAsync("large-64KB", 10, 64 * 1024);

        async Task<double> MeasureBatchSizeAsync(string label, int batchCount, int extraTextBytes)
        {
            var bodySuffix = extraTextBytes > 0 ? new string('P', extraTextBytes) : string.Empty;
            var warmBatch = Enumerable.Range(0, Math.Min(batchCount, 20))
                .Select(i => new ClaimRoundTripPayload(Guid.NewGuid(), $"warm-{label}-{i:D4}-{bodySuffix}"))
                .ToArray();
            await using (var conn = new SqlConnection(db.ConnectionString))
            {
                await conn.OpenAsync();
                await using var tx = await conn.BeginTransactionAsync();
                await batchPublisher.EnqueueBatchAsync(conn, tx, warmBatch, e => new DapperOutboxPublishOptions { MessageId = $"w-{label}-{e.CorrelationKey:N}" });
                await tx.CommitAsync();
            }

            var warmed = await store.Claim(warmBatch.Length, TimeSpan.FromMinutes(1), ["mem"]);
            Assert.Equal(warmBatch.Length, warmed.Count);

            var bytesPerRowTrials = new double[trials];
            for (var t = 0; t < trials; t++)
            {
                var batch = Enumerable.Range(0, batchCount)
                    .Select(i => new ClaimRoundTripPayload(Guid.NewGuid(), $"m-{label}-t{t}-{i:D4}-{bodySuffix}"))
                    .ToArray();
                await using (var conn = new SqlConnection(db.ConnectionString))
                {
                    await conn.OpenAsync();
                    await using var tx = await conn.BeginTransactionAsync();
                    await batchPublisher.EnqueueBatchAsync(conn, tx, batch, e => new DapperOutboxPublishOptions { MessageId = $"{label}-t{t}-{e.CorrelationKey:N}" });
                    await tx.CommitAsync();
                }

                var before = GC.GetTotalAllocatedBytes(precise: false);
                var claimed = await store.Claim(batchCount, TimeSpan.FromMinutes(1), ["mem"]);
                var after = GC.GetTotalAllocatedBytes(precise: false);

                Assert.Equal(batchCount, claimed.Count);
                bytesPerRowTrials[t] = (double)(after - before) / batchCount;
            }

            var minBytes = bytesPerRowTrials.Min();
            output.WriteLine(
                $"SQL Server ClaimAsync({batchCount}, {label}) B/row across {trials} trials: " +
                $"{string.Join(", ", bytesPerRowTrials.Select(b => $"{b:F0} B"))} (min={minBytes:F0} B/row)");
            return minBytes;
        }

        // Measured on real SQL Server 2022:
        //   net10.0 / SqlClient 6.1.7: Default = 1,715 / 12,440 / 337,882 B/row vs SequentialAccess = 1,143 / 5,222 / 249,378 B/row
        //   net8.0  / SqlClient 5.1.9: Default = 4.8 MB/row on 64KB vs SequentialAccess = 1,558 / 16,035 / 460,576 B/row
#if NET10_0_OR_GREATER
        const double maxSmallBytes = 1_550;
        const double maxMediumBytes = 9_500;
        const double maxLargeBytes = 295_000;
#else
        const double maxSmallBytes = 2_000;
        const double maxMediumBytes = 22_000;
        const double maxLargeBytes = 650_000;
#endif
        Assert.True(
            minSmall < maxSmallBytes,
            $"Expected SQL Server ClaimAsync(100, small-62B) min allocation < {maxSmallBytes:F0} B/row under SequentialAccess, measured {minSmall:F0} B/row.");
        Assert.True(
            minMedium < maxMediumBytes,
            $"Expected SQL Server ClaimAsync(50, medium-2KB) min allocation < {maxMediumBytes:F0} B/row under SequentialAccess, measured {minMedium:F0} B/row.");
        Assert.True(
            minLarge < maxLargeBytes,
            $"Expected SQL Server ClaimAsync(10, large-64KB) min allocation < {maxLargeBytes:F0} B/row under SequentialAccess, measured {minLarge:F0} B/row.");
    }

    private static void AssertEnvelopeEqual(MessageEnvelope expected, MessageEnvelope actual)
    {
        Assert.Equal(expected.MessageId, actual.MessageId);
        Assert.Equal(expected.MessageType, actual.MessageType);
        Assert.Equal(expected.SchemaVersion, actual.SchemaVersion);
        Assert.Equal(expected.ContentType, actual.ContentType);
        Assert.Equal(expected.CreatedAtUtc, actual.CreatedAtUtc);
        Assert.Equal(TimeSpan.Zero, actual.CreatedAtUtc.Offset);
        Assert.Equal(expected.CorrelationId, actual.CorrelationId);
        Assert.Equal(expected.CausationId, actual.CausationId);
        Assert.Equal(expected.TraceParent, actual.TraceParent);
        Assert.Equal(expected.TenantId, actual.TenantId);
        Assert.Equal(expected.PartitionKey, actual.PartitionKey);
        Assert.Equal(expected.Headers.Count, actual.Headers.Count);
        foreach (var kv in expected.Headers)
        {
            Assert.True(actual.Headers.TryGetValue(kv.Key, out var actualVal), $"Missing header '{kv.Key}'.");
            Assert.Equal(kv.Value, actualVal);
        }

        Assert.Equal(expected.Body.ToArray(), actual.Body.ToArray());
    }

    private sealed class StaticTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private static PerfOrderEvent[] CreateEvents(int count, string prefix) =>
        Enumerable.Range(0, count)
            .Select(i => new PerfOrderEvent(Guid.NewGuid(), $"{prefix}-{i:D4}", 10m + i))
            .ToArray();
}
