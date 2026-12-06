using System.Data;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using BenchmarkDotNet.Attributes;
using Dapper;
using Microsoft.EntityFrameworkCore;

namespace Aster.Benchmarks.Persistence;

internal sealed class BenchEfDbContext(DbContextOptions<BenchEfDbContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
    }
}

internal static class DapperAotQueries
{
    [DapperAot(true)]
    public static List<BenchClaimRow> ClaimAot(BenchDbConnection conn, string sql, int batch) =>
        SqlMapper.Query<BenchClaimRow>(conn, sql, new { batch }).AsList();

    [DapperAot(true)]
    public static int? CheckInboxAot(BenchDbConnection conn, string sql, string consumerName, string transportName, string messageId) =>
        SqlMapper.ExecuteScalar<int?>(conn, sql, new { consumerName, transportName, messageId });

    [DapperAot(true)]
    public static int InsertInboxAot(BenchDbConnection conn, string sql, string consumerName, string transportName, string messageId, string messageType, DateTime processedAtUtc) =>
        SqlMapper.Execute(conn, sql, new { consumerName, transportName, messageId, messageType, processedAtUtc });

    [DapperAot(true)]
    public static int EnqueueSingleAot(BenchDbConnection conn, string sql, Guid id, string messageId, string messageType, int schemaVersion, string contentType, string payload, string headers, DateTime createdAtUtc) =>
        SqlMapper.Execute(conn, sql, new { id, messageId, messageType, schemaVersion, contentType, payload, headers, createdAtUtc });
}

[MemoryDiagnoser]
public class PersistenceStoreBenchmarks : IDisposable
{
    private const int ClaimBatchSize = 100;

    private const string ClaimSql = """
        SELECT TOP (@batch)
            d.Id, d.LeaseToken, d.AttemptCount, d.TransportName, d.Destination, d.RoutingKey,
            m.MessageId, m.MessageType, m.SchemaVersion, m.ContentType, m.Payload, m.Headers, m.CreatedAtUtc
        FROM [messaging].[OutboxDeliveries] d
        INNER JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId
        WHERE d.Status < 2;
        """;

    private const string InboxCheckSql = """
        SELECT TOP (1) 1 FROM [messaging].[InboxMessages]
        WHERE [ConsumerName] = @consumerName AND [TransportName] = @transportName AND [MessageId] = @messageId;
        """;

    private const string InboxInsertSql = """
        INSERT INTO [messaging].[InboxMessages] ([ConsumerName], [TransportName], [MessageId], [MessageType], [ProcessedAtUtc])
        OUTPUT 1
        SELECT @consumerName, @transportName, @messageId, @messageType, @processedAtUtc
        WHERE NOT EXISTS (
            SELECT 1 FROM [messaging].[InboxMessages]
            WHERE [ConsumerName] = @consumerName AND [TransportName] = @transportName AND [MessageId] = @messageId
        );
        """;

    private const string EnqueueSingleSql = """
        INSERT INTO [messaging].[OutboxMessages] ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc])
        VALUES (@id, @messageId, @messageType, @schemaVersion, @contentType, @payload, @headers, @createdAtUtc);
        """;

    private BenchDbConnection _conn = null!;
    private BenchEfDbContext _efContext = null!;
    private OutboxMessage[] _efBatch = null!;

    private static readonly Func<BenchEfDbContext, int, IEnumerable<BenchClaimRow>> CompiledClaimQuery =
        EF.CompileQuery((BenchEfDbContext ctx, int batch) =>
            ctx.Set<OutboxDelivery>()
                .AsNoTracking()
                .Where(d => (int)d.Status < 2)
                .Join(
                    ctx.Set<OutboxMessage>().AsNoTracking(),
                    d => d.OutboxMessageId,
                    m => m.Id,
                    (d, m) => new BenchClaimRow
                    {
                        Id = d.Id,
                        LeaseToken = d.LeaseToken ?? Guid.Empty,
                        AttemptCount = d.AttemptCount,
                        TransportName = d.TransportName,
                        Destination = d.Destination,
                        RoutingKey = d.RoutingKey,
                        MessageId = m.MessageId,
                        MessageType = m.MessageType,
                        SchemaVersion = m.SchemaVersion,
                        ContentType = m.ContentType,
                        Payload = m.Payload,
                        Headers = m.Headers,
                        CreatedAtUtc = m.CreatedAtUtc,
                    })
                .Take(batch));

    private static readonly Func<BenchEfDbContext, string, string, string, bool> CompiledInboxExists =
        EF.CompileQuery((BenchEfDbContext ctx, string c, string t, string m) =>
            ctx.Set<InboxMessage>().AsNoTracking().Any(x => x.ConsumerName == c && x.TransportName == t && x.MessageId == m));

    [GlobalSetup]
    public void Setup()
    {
        _conn = new BenchDbConnection(ClaimBatchSize);
        var opts = new DbContextOptionsBuilder<BenchEfDbContext>()
            .UseSqlServer(_conn)
            .Options;
        _efContext = new BenchEfDbContext(opts);

        var fixedUtc = new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
        _efBatch = Enumerable.Range(0, 64)
            .Select(i => new OutboxMessage
            {
                Id = Guid.NewGuid(),
                MessageId = $"bench-{i:D4}",
                MessageType = "bench.order",
                SchemaVersion = 1,
                ContentType = "application/json",
                Payload = """{"orderId":"ord-1"}""",
                Headers = """{"x-trace":"1"}""",
                CreatedAtUtc = fixedUtc,
            })
            .ToArray();
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            _efContext?.Dispose();
            _conn?.Dispose();
        }
    }

    [Benchmark(Baseline = true)]
    public List<BenchClaimRow> Claim100_HandWritten_AdoNet()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = ClaimSql;
        var p = cmd.CreateParameter();
        p.ParameterName = "@batch";
        p.DbType = DbType.Int32;
        p.Value = ClaimBatchSize;
        cmd.Parameters.Add(p);

        using var reader = cmd.ExecuteReader();
        var list = new List<BenchClaimRow>(ClaimBatchSize);
        while (reader.Read())
        {
            list.Add(new BenchClaimRow
            {
                Id = reader.GetGuid(0),
                LeaseToken = reader.GetGuid(1),
                AttemptCount = reader.GetInt32(2),
                TransportName = reader.GetString(3),
                Destination = reader.GetString(4),
                RoutingKey = reader.IsDBNull(5) ? null : reader.GetString(5),
                MessageId = reader.GetString(6),
                MessageType = reader.GetString(7),
                SchemaVersion = reader.GetInt32(8),
                ContentType = reader.GetString(9),
                Payload = reader.GetString(10),
                Headers = reader.GetString(11),
                CreatedAtUtc = reader.GetDateTime(12),
            });
        }

        return list;
    }

    [Benchmark]
    public List<BenchClaimRow> Claim100_Dapper_CommandDefinition() =>
        _conn.Query<BenchClaimRow>(new CommandDefinition(ClaimSql, new { batch = ClaimBatchSize })).AsList();

    [Benchmark]
    public List<BenchClaimRow> Claim100_DapperAot() =>
        DapperAotQueries.ClaimAot(_conn, ClaimSql, ClaimBatchSize);

    [Benchmark]
    public List<OutboxDelivery> Claim100_EfCore_Tracking()
    {
        _efContext.ChangeTracker.Clear();
        return _efContext.Set<OutboxDelivery>()
            .Where(o => (int)o.Status < 2)
            .Take(ClaimBatchSize)
            .ToList();
    }

    [Benchmark]
    public List<OutboxDelivery> Claim100_EfCore_NoTracking() =>
        _efContext.Set<OutboxDelivery>()
            .AsNoTracking()
            .Where(o => (int)o.Status < 2)
            .Take(ClaimBatchSize)
            .ToList();

    [Benchmark]
    public List<BenchClaimRow> Claim100_EfCore_CompiledQuery() =>
        CompiledClaimQuery(_efContext, ClaimBatchSize).ToList();

    [Benchmark]
    public bool InboxCheck_HandWritten_AdoNet()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = InboxCheckSql;
        AddInboxKeyParams(cmd);
        return cmd.ExecuteScalar() is not null;
    }

    [Benchmark]
    public bool InboxCheck_Dapper() =>
        _conn.ExecuteScalar<int?>(new CommandDefinition(InboxCheckSql, new { consumerName = "ep", transportName = "rabbit", messageId = "m1" })).HasValue;

    [Benchmark]
    public bool InboxCheck_DapperAot() =>
        DapperAotQueries.CheckInboxAot(_conn, InboxCheckSql, "ep", "rabbit", "m1").HasValue;

    [Benchmark]
    public bool InboxCheck_EfCore_CompiledQuery() =>
        CompiledInboxExists(_efContext, "ep", "rabbit", "m1");

    [Benchmark]
    public bool InboxCheck_EfCore_NoTracking() =>
        _efContext.Set<InboxMessage>().AsNoTracking().Any(x => x.ConsumerName == "ep" && x.TransportName == "rabbit" && x.MessageId == "m1");

    [Benchmark]
    public int InboxInsert_HandWritten_AdoNet()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = InboxInsertSql;
        AddInboxKeyParams(cmd);
        return Convert.ToInt32(cmd.ExecuteScalar() ?? 0, System.Globalization.CultureInfo.InvariantCulture);
    }

    [Benchmark]
    public int InboxInsert_Dapper() =>
        _conn.ExecuteScalar<int?>(new CommandDefinition(
            InboxInsertSql,
            new { consumerName = "ep", transportName = "rabbit", messageId = "m1", messageType = "bench.order", processedAtUtc = DateTime.UtcNow })) ?? 0;

    [Benchmark]
    public int InboxInsert_DapperAot() =>
        DapperAotQueries.InsertInboxAot(_conn, InboxInsertSql, "ep", "rabbit", "m1", "bench.order", DateTime.UtcNow);

    [Benchmark]
    public int EnqueueSingle_HandWritten_AdoNet()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = EnqueueSingleSql;
        var p = cmd.CreateParameter();
        p.ParameterName = "@id";
        p.Value = Guid.NewGuid();
        cmd.Parameters.Add(p);
        return cmd.ExecuteNonQuery();
    }

    [Benchmark]
    public int EnqueueSingle_Dapper() =>
        _conn.Execute(new CommandDefinition(
            EnqueueSingleSql,
            new
            {
                id = Guid.NewGuid(),
                messageId = "m1",
                messageType = "bench.order",
                schemaVersion = 1,
                contentType = "application/json",
                payload = """{"orderId":"ord-1"}""",
                headers = "{}",
                createdAtUtc = DateTime.UtcNow,
            }));

    [Benchmark]
    public int EnqueueSingle_DapperAot() =>
        DapperAotQueries.EnqueueSingleAot(
            _conn,
            EnqueueSingleSql,
            Guid.NewGuid(),
            "m1",
            "bench.order",
            1,
            "application/json",
            """{"orderId":"ord-1"}""",
            "{}",
            DateTime.UtcNow);

    [Benchmark]
    public int EnqueueBatch64_Dapper_CommandDefinition()
    {
        var dp = new DynamicParameters();
        for (var i = 0; i < 64; i++)
        {
            dp.Add($"@id{i}", _efBatch[i].Id, DbType.Guid);
            dp.Add($"@m{i}", _efBatch[i].MessageId, DbType.String, size: 128);
        }

        return _conn.Execute(new CommandDefinition(EnqueueSingleSql, dp));
    }

    internal static void VerifyParity()
    {
        var b = new PersistenceStoreBenchmarks();
        b.Setup();
        try
        {
            var r1 = b.Claim100_HandWritten_AdoNet();
            var r2 = b.Claim100_Dapper_CommandDefinition();
            var r3 = b.Claim100_DapperAot();
            var r4 = b.Claim100_EfCore_Tracking();
            var r5 = b.Claim100_EfCore_NoTracking();
            var r6 = b.Claim100_EfCore_CompiledQuery();

            if (r1.Count != ClaimBatchSize || r2.Count != ClaimBatchSize || r3.Count != ClaimBatchSize
                || r4.Count != ClaimBatchSize || r5.Count != ClaimBatchSize || r6.Count != ClaimBatchSize)
            {
                throw new InvalidOperationException("Claim batch parity count mismatch.");
            }

            if (r1[0].MessageId != r2[0].MessageId || r2[0].MessageId != r3[0].MessageId || r3[0].MessageId != r6[0].MessageId)
            {
                throw new InvalidOperationException("Claim batch DTO field parity mismatch.");
            }

            if (b.InboxCheck_HandWritten_AdoNet() || b.InboxCheck_Dapper() || b.InboxCheck_DapperAot()
                || b.InboxCheck_EfCore_CompiledQuery() || b.InboxCheck_EfCore_NoTracking())
            {
                throw new InvalidOperationException("InboxCheck parity mismatch.");
            }

            if (b.InboxInsert_HandWritten_AdoNet() != 1 || b.InboxInsert_Dapper() != 1 || b.InboxInsert_DapperAot() != 1)
            {
                throw new InvalidOperationException("InboxInsert parity mismatch.");
            }

            if (b.EnqueueSingle_HandWritten_AdoNet() != 1 || b.EnqueueSingle_Dapper() != 1
                || b.EnqueueSingle_DapperAot() != 1 || b.EnqueueBatch64_Dapper_CommandDefinition() != 1)
            {
                throw new InvalidOperationException("Enqueue parity mismatch.");
            }
        }
        finally
        {
            b.Cleanup();
        }
    }

    private static void AddInboxKeyParams(System.Data.Common.DbCommand cmd)
    {
        var p1 = cmd.CreateParameter();
        p1.ParameterName = "@consumerName";
        p1.Value = "ep";
        cmd.Parameters.Add(p1);
        var p2 = cmd.CreateParameter();
        p2.ParameterName = "@transportName";
        p2.Value = "rabbit";
        cmd.Parameters.Add(p2);
        var p3 = cmd.CreateParameter();
        p3.ParameterName = "@messageId";
        p3.Value = "m1";
        cmd.Parameters.Add(p3);
    }
}
