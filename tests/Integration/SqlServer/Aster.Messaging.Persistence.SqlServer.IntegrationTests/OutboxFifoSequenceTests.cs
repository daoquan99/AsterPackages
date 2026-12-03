using System.Data;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

/// <summary>
/// Integration tests for Phase 10 R10-26 deterministic outbox FIFO tie-breaker (<c>OutboxDeliveries.Sequence</c>)
/// and SQL Server dialect validation on <see cref="SqlServerStoreSchemaValidator"/>.
/// </summary>
[Collection(SqlServerTestGroup.Name)]
public sealed class OutboxFifoSequenceTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Claim_SameTimestampAndReverseGuidIds_PreservesInsertionOrder_50Iterations()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var baseUtc = new DateTime(2026, 6, 15, 12, 0, 0, DateTimeKind.Utc);

        for (var iter = 0; iter < 50; iter++)
        {
            var stamp = baseUtc.AddSeconds(iter);
            // Deliberately sort delivery IDs descending (g0 > g1 > g2 in SQL Server uniqueidentifier sort order)
            // so Guid tie-breaking would invert the true insertion order [0, 1, 2].
            var orderedGuids = new[]
            {
                Guid.NewGuid(),
                Guid.NewGuid(),
                Guid.NewGuid(),
            }
            .OrderByDescending(static g => new System.Data.SqlTypes.SqlGuid(g))
            .ToArray();

            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync();
            for (var row = 0; row < 3; row++)
            {
                await InsertSingleDeliveryWithExplicitIdAsync(
                    conn,
                    orderedGuids[row],
                    $"fifo-{iter:D2}-{row}",
                    "mem",
                    stamp,
                    stamp);
            }

            var claimed = await store.Claim(3, TimeSpan.FromMinutes(5), ["mem"]);
            Assert.Equal(3, claimed.Count);
            Assert.Equal(orderedGuids, claimed.Select(c => c.DeliveryId).ToArray());

            foreach (var item in claimed)
            {
                Assert.True(await store.MarkPublished(item.DeliveryId, item.LeaseToken));
            }
        }
    }

    [Fact]
    public async Task Migration_FromAddSagaStatesWithExistingRows_BackfillsSequenceAndPreservesFifo()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        var ctxOptions = new DbContextOptionsBuilder<AsterMessagingSchemaDbContext>()
            .UseSqlServer(db.ConnectionString)
            .Options;

        await using (var preCtx = new AsterMessagingSchemaDbContext(ctxOptions))
        {
            var migrator = preCtx.GetService<IMigrator>();
            await migrator.MigrateAsync("20261130224344_AddSagaStates");

            var stamp = new DateTime(2026, 6, 15, 8, 0, 0, DateTimeKind.Utc);
            var existingIdsDesc = Enumerable.Range(0, 5)
                .Select(_ => Guid.NewGuid())
                .OrderByDescending(static g => new System.Data.SqlTypes.SqlGuid(g))
                .ToArray();

            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync();
            for (var i = 0; i < existingIdsDesc.Length; i++)
            {
                await InsertSingleDeliveryWithExplicitIdAsync(
                    conn,
                    existingIdsDesc[i],
                    $"pre-mig-{i}",
                    "mem",
                    stamp.AddMinutes(i), // staggered CreatedAtUtc before sequence backfill
                    stamp);
            }
        }

        // Apply latest migrations including AddOutboxDeliverySequence on non-empty existing tables.
        await using (var latestCtx = new AsterMessagingSchemaDbContext(ctxOptions))
        {
            await latestCtx.Database.MigrateAsync();
            Assert.False(latestCtx.Database.HasPendingModelChanges());
        }

        await using (var verifyConn = new SqlConnection(db.ConnectionString))
        {
            await verifyConn.OpenAsync();

            // Sequence column must exist as bigint IDENTITY(1,1) NOT NULL and existing rows must have 1..5.
            await using (var colCmd = verifyConn.CreateCommand())
            {
                colCmd.CommandText = """
                    SELECT
                        c.is_identity,
                        c.is_nullable,
                        TYPE_NAME(c.user_type_id) AS TypeName,
                        COUNT(*) OVER () AS _ignored
                    FROM sys.columns c
                    JOIN sys.tables t ON t.object_id = c.object_id
                    JOIN sys.schemas s ON s.schema_id = t.schema_id
                    WHERE s.name = N'messaging' AND t.name = N'OutboxDeliveries' AND c.name = N'Sequence';
                    """;
                await using var reader = await colCmd.ExecuteReaderAsync();
                Assert.True(await reader.ReadAsync());
                Assert.True(reader.GetBoolean(0));
                Assert.False(reader.GetBoolean(1));
                Assert.Equal("bigint", reader.GetString(2));
            }

            // IX_OutboxDeliveries_Claim must have key columns (NextAttemptAtUtc, CreatedAtUtc, Sequence) + INCLUDE (TransportName).
            await using (var idxCmd = verifyConn.CreateCommand())
            {
                idxCmd.CommandText = """
                    SELECT c.name, ic.is_included_column, ic.key_ordinal
                    FROM sys.index_columns ic
                    JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                    JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                    JOIN sys.tables t ON t.object_id = ic.object_id
                    JOIN sys.schemas s ON s.schema_id = t.schema_id
                    WHERE s.name = N'messaging' AND t.name = N'OutboxDeliveries' AND i.name = N'IX_OutboxDeliveries_Claim'
                    ORDER BY ic.is_included_column, ic.key_ordinal, c.name;
                    """;
                var keyCols = new List<string>();
                var includedCols = new List<string>();
                await using var reader = await idxCmd.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    if (reader.GetBoolean(1))
                    {
                        includedCols.Add(reader.GetString(0));
                    }
                    else
                    {
                        keyCols.Add(reader.GetString(0));
                    }
                }

                Assert.Equal(["NextAttemptAtUtc", "CreatedAtUtc", "Sequence"], keyCols);
                Assert.Equal(["TransportName"], includedCols);
            }

            // Insert 2 new rows with identical NextAttemptAtUtc and CreatedAtUtc + reverse GUID order; verify continuous sequence & FIFO.
            var sameStamp = new DateTime(2026, 6, 15, 9, 0, 0, DateTimeKind.Utc);
            var postIds = new[] { Guid.NewGuid(), Guid.NewGuid() }
                .OrderByDescending(static g => new System.Data.SqlTypes.SqlGuid(g))
                .ToArray();

            await InsertSingleDeliveryWithExplicitIdAsync(verifyConn, postIds[0], "post-mig-0", "mem", sameStamp, sameStamp);
            await InsertSingleDeliveryWithExplicitIdAsync(verifyConn, postIds[1], "post-mig-1", "mem", sameStamp, sameStamp);

            await using (var seqCmd = verifyConn.CreateCommand())
            {
                seqCmd.CommandText = """
                    SELECT Id, Sequence
                    FROM [messaging].[OutboxDeliveries]
                    WHERE Id IN (@id0, @id1)
                    ORDER BY Sequence ASC;
                    """;
                seqCmd.Parameters.Add("@id0", SqlDbType.UniqueIdentifier).Value = postIds[0];
                seqCmd.Parameters.Add("@id1", SqlDbType.UniqueIdentifier).Value = postIds[1];
                await using var seqReader = await seqCmd.ExecuteReaderAsync();
                Assert.True(await seqReader.ReadAsync());
                Assert.Equal(postIds[0], seqReader.GetGuid(0));
                Assert.Equal(6L, seqReader.GetInt64(1));
                Assert.True(await seqReader.ReadAsync());
                Assert.Equal(postIds[1], seqReader.GetGuid(0));
                Assert.Equal(7L, seqReader.GetInt64(1));
            }

            var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
            var claimed = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
            Assert.Equal(7, claimed.Count);
            Assert.Equal(postIds[0], claimed[5].DeliveryId);
            Assert.Equal(postIds[1], claimed[6].DeliveryId);
        }
    }

    [Fact]
    public async Task SchemaValidator_NonSqlServerDialectAnnotation_ThrowsMessagingConfigurationException()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<MismatchedDialectDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<MismatchedDialectDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        var validator = sp.GetServices<IHostedService>()
            .Single(s => s.GetType().Name.Contains("SqlServerStoreSchemaValidator", StringComparison.Ordinal));

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => validator.StartAsync(CancellationToken.None));
        Assert.Contains("PostgreSql", ex.Message, StringComparison.Ordinal);
        Assert.Contains("SqlServer", ex.Message, StringComparison.Ordinal);
    }

    private static async Task InsertSingleDeliveryWithExplicitIdAsync(
        SqlConnection conn,
        Guid deliveryId,
        string messageId,
        string transportName,
        DateTime createdAtUtc,
        DateTime nextAttemptAtUtc)
    {
        var msgId = Guid.NewGuid();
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
        cmd.Parameters.Add("@delId", SqlDbType.UniqueIdentifier).Value = deliveryId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@transport", SqlDbType.NVarChar, 128).Value = transportName;
        cmd.Parameters.Add("@nextAttempt", SqlDbType.DateTime2).Value = nextAttemptAtUtc;
        cmd.Parameters.Add("@created", SqlDbType.DateTime2).Value = createdAtUtc;
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed class MismatchedDialectDbContext(DbContextOptions<MismatchedDialectDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, "messaging");
        }
    }
}
