using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.PostgreSql.IntegrationTests;

/// <summary>
/// Integration tests for PostgreSQL deterministic outbox FIFO tie-breaker (<c>OutboxDeliveries.Sequence</c>)
/// and snapshot consistency of <see cref="PostgreSqlOutboxStore.GetStatistics"/>.
/// </summary>
[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlFifoSequenceTests(PostgreSqlContainerFixture fixture)
{
    [Fact]
    public async Task Claim_SameTransactionNowDefaultAndReverseGuidIds_PreservesInsertionOrder_50Iterations()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var store = sp.GetRequiredService<Aster.Messaging.Persistence.IOutboxStore>();

        for (var iter = 0; iter < 50; iter++)
        {
            // PostgreSQL now() returns transaction start timestamp (identical across all statements in one transaction).
            // Sort delivery GUIDs descending so any fallback to "Id" ASC would invert [0, 1, 2].
            var orderedGuids = new[]
            {
                Guid.NewGuid(),
                Guid.NewGuid(),
                Guid.NewGuid(),
            }
            .OrderByDescending(static g => g)
            .ToArray();

            await InsertThreeInSingleTransactionWithNowAsync(db.ConnectionString, orderedGuids, iter);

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
    public async Task Migration_FromInitialWithExistingRows_BackfillsIdentitySequenceAndPreservesFifo()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        var ctxOptions = new DbContextOptionsBuilder<AsterPostgreSqlMessagingSchemaDbContext>()
            .UseNpgsql(db.ConnectionString)
            .Options;

        await using (var initialCtx = new AsterPostgreSqlMessagingSchemaDbContext(ctxOptions))
        {
            var migrator = initialCtx.GetService<IMigrator>();
            await migrator.MigrateAsync("20261202025623_InitialPostgreSqlMessagingSchema");

            var stamp = new DateTime(2026, 6, 15, 8, 0, 0, DateTimeKind.Utc);
            await using var conn = new NpgsqlConnection(db.ConnectionString);
            await conn.OpenAsync();
            for (var i = 0; i < 5; i++)
            {
                var delId = Guid.NewGuid();
                var msgId = Guid.NewGuid();
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = """
                    INSERT INTO "messaging"."OutboxMessages"
                        ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc")
                    VALUES
                        (@msgId, @messageId, 'orders.order-created', 1, 'application/json', '{}', '{}', @created);
                    INSERT INTO "messaging"."OutboxDeliveries"
                        ("Id", "OutboxMessageId", "TransportName", "Destination", "Status", "AttemptCount", "NextAttemptAtUtc", "CreatedAtUtc")
                    VALUES
                        (@delId, @msgId, 'mem', 'publish:orders.order-created/v1', 0, 0, @nextAttempt, @created);
                    """;
                cmd.Parameters.AddWithValue("msgId", msgId);
                cmd.Parameters.AddWithValue("delId", delId);
                cmd.Parameters.AddWithValue("messageId", $"pg-premig-{i}");
                cmd.Parameters.Add(new NpgsqlParameter("nextAttempt", NpgsqlDbType.TimestampTz) { Value = stamp });
                cmd.Parameters.Add(new NpgsqlParameter("created", NpgsqlDbType.TimestampTz) { Value = stamp.AddMinutes(i) });
                await cmd.ExecuteNonQueryAsync();
            }
        }

        // Apply latest migrations including AddOutboxDeliverySequence on non-empty table.
        await using (var latestCtx = new AsterPostgreSqlMessagingSchemaDbContext(ctxOptions))
        {
            await latestCtx.Database.MigrateAsync();
            Assert.False(latestCtx.Database.HasPendingModelChanges());
        }

        // Insert 2 new rows in one transaction with identical timestamps & reverse GUID order -> Sequence 6, 7.
        var postGuids = new[] { Guid.NewGuid(), Guid.NewGuid() }
            .OrderByDescending(static g => g)
            .ToArray();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();

            // Verify Sequence column is GENERATED ALWAYS AS IDENTITY NOT NULL.
            await using (var metaCmd = conn.CreateCommand())
            {
                metaCmd.CommandText = """
                    SELECT data_type, is_nullable, is_identity, identity_generation
                    FROM information_schema.columns
                    WHERE table_schema = 'messaging'
                      AND table_name = 'OutboxDeliveries'
                      AND column_name = 'Sequence';
                    """;
                await using var reader = await metaCmd.ExecuteReaderAsync();
                Assert.True(await reader.ReadAsync());
                Assert.Equal("bigint", reader.GetString(0));
                Assert.Equal("NO", reader.GetString(1));
                Assert.Equal("YES", reader.GetString(2));
                Assert.Equal("ALWAYS", reader.GetString(3));
            }

            await using var tx = await conn.BeginTransactionAsync();
            for (var i = 0; i < 2; i++)
            {
                var msgId = Guid.NewGuid();
                await using var cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = """
                    INSERT INTO "messaging"."OutboxMessages"
                        ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc")
                    VALUES
                        (@msgId, @messageId, 'orders.order-created', 1, 'application/json', '{}', '{}', now());
                    INSERT INTO "messaging"."OutboxDeliveries"
                        ("Id", "OutboxMessageId", "TransportName", "Destination", "Status", "AttemptCount", "NextAttemptAtUtc", "CreatedAtUtc")
                    VALUES
                        (@delId, @msgId, 'mem', 'publish:orders.order-created/v1', 0, 0, now(), now());
                    """;
                cmd.Parameters.AddWithValue("msgId", msgId);
                cmd.Parameters.AddWithValue("delId", postGuids[i]);
                cmd.Parameters.AddWithValue("messageId", $"pg-postmig-{i}");
                await cmd.ExecuteNonQueryAsync();
            }

            await tx.CommitAsync();

            await using var checkCmd = conn.CreateCommand();
            checkCmd.CommandText = """
                SELECT "Id", "Sequence"
                FROM "messaging"."OutboxDeliveries"
                WHERE "Id" = ANY(@ids)
                ORDER BY "Sequence" ASC;
                """;
            checkCmd.Parameters.Add(new NpgsqlParameter("ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid) { Value = postGuids });
            await using var seqReader = await checkCmd.ExecuteReaderAsync();
            Assert.True(await seqReader.ReadAsync());
            Assert.Equal(postGuids[0], seqReader.GetGuid(0));
            Assert.Equal(6L, seqReader.GetInt64(1));
            Assert.True(await seqReader.ReadAsync());
            Assert.Equal(postGuids[1], seqReader.GetGuid(0));
            Assert.Equal(7L, seqReader.GetInt64(1));
        }

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var store = sp.GetRequiredService<Aster.Messaging.Persistence.IOutboxStore>();
        var claimed = await store.Claim(10, TimeSpan.FromMinutes(5), ["mem"]);
        Assert.Equal(7, claimed.Count);
        Assert.Equal(postGuids[0], claimed[5].DeliveryId);
        Assert.Equal(postGuids[1], claimed[6].DeliveryId);
    }

    private static async Task InsertThreeInSingleTransactionWithNowAsync(string connectionString, Guid[] deliveryIds, int iter)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        for (var row = 0; row < 3; row++)
        {
            var msgId = Guid.NewGuid();
            await using var cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                INSERT INTO "messaging"."OutboxMessages"
                    ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc")
                VALUES
                    (@msgId, @messageId, 'orders.order-created', 1, 'application/json', '{}', '{}', now());
                INSERT INTO "messaging"."OutboxDeliveries"
                    ("Id", "OutboxMessageId", "TransportName", "Destination", "Status", "AttemptCount", "NextAttemptAtUtc", "CreatedAtUtc")
                VALUES
                    (@delId, @msgId, 'mem', 'publish:orders.order-created/v1', 0, 0, now(), now());
                """;
            cmd.Parameters.AddWithValue("msgId", msgId);
            cmd.Parameters.AddWithValue("delId", deliveryIds[row]);
            cmd.Parameters.AddWithValue("messageId", $"pg-fifo-{iter:D2}-{row}");
            await cmd.ExecuteNonQueryAsync();
        }

        await tx.CommitAsync();
    }
}
