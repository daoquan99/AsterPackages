using System.Data;
using System.Data.Common;
using Aster.Messaging.Persistence.Dapper;
using Aster.Messaging.Persistence.Dapper.SqlServer;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using BenchmarkDotNet.Attributes;
using Dapper;
using Microsoft.Data.SqlClient;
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

    [DapperAot(true)]
    public static int EnqueueBatch64Aot(BenchDbConnection conn, string sql, OutboxMessage[] batch)
    {
        var count = 0;
        for (var i = 0; i < batch.Length; i++)
        {
            var m = batch[i];
            count += SqlMapper.Execute(conn, sql, new
            {
                id = m.Id,
                messageId = m.MessageId,
                messageType = m.MessageType,
                schemaVersion = m.SchemaVersion,
                contentType = m.ContentType,
                payload = m.Payload,
                headers = m.Headers,
                createdAtUtc = m.CreatedAtUtc,
            });
        }

        return count;
    }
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
    private DbTransaction _benchTx = null!;
    private SqlConnection _unconnectedSqlConn = null!;
    private SqlMapper.Identity _dapperIdentity = null!;
    private BenchEfDbContext _efContext = null!;
    private OutboxMessage[] _efBatch = null!;
    private SqlServerDapperPersistenceProvider _dapperProvider = null!;
    private OutboxMessageRecord[] _dapperBatch = null!;
    private OutboxDeliveryRecord[] _dapperSingleDelivery = null!;
    private OutboxDeliveryRecord[] _dapperDeliveries = null!;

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
        _benchTx = _conn.BeginTransaction();
        _unconnectedSqlConn = new SqlConnection();
        _conn.Execute("SELECT 1;", new CaptureIdentityParams(id => _dapperIdentity = id));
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

        _dapperProvider = new SqlServerDapperPersistenceProvider();
        _dapperBatch = _efBatch
            .Select(m => new OutboxMessageRecord(
                m.Id,
                m.MessageId,
                m.MessageType,
                m.SchemaVersion,
                m.ContentType,
                m.CreatedAtUtc,
                CorrelationId: "corr-1",
                CausationId: null,
                TraceParent: null,
                TenantId: null,
                PartitionKey: null,
                HeadersJson: m.Headers,
                PayloadText: m.Payload))
            .ToArray();

        _dapperDeliveries = _dapperBatch
            .Select(m => new OutboxDeliveryRecord(
                Guid.NewGuid(),
                m.Id,
                "rabbit",
                "publish:bench.order/v1",
                RoutingKey: "ord",
                Status: 0,
                AttemptCount: 0,
                ScheduledNextAttemptAtUtc: null))
            .ToArray();
        _dapperSingleDelivery = [_dapperDeliveries[0]];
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
            _benchTx?.Dispose();
            _conn?.Dispose();
            _unconnectedSqlConn?.Dispose();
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
    public bool InboxCheck_EfCore_Tracking()
    {
        _efContext.ChangeTracker.Clear();
        return _efContext.Set<InboxMessage>().FirstOrDefault(x => x.ConsumerName == "ep" && x.TransportName == "rabbit" && x.MessageId == "m1") is not null;
    }

    [Benchmark]
    public int InboxInsert_HandWritten_AdoNet()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = InboxInsertSql;
        AddInboxKeyParams(cmd);
        AddInboxValueParams(cmd);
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
    public int InboxInsert_EfCore_SaveChanges()
    {
        _efContext.ChangeTracker.Clear();
        _efContext.Set<InboxMessage>().Add(new InboxMessage
        {
            ConsumerName = "ep",
            TransportName = "rabbit",
            MessageId = "m1",
            MessageType = "bench.order",
            ProcessedAtUtc = DateTime.UtcNow,
        });
        return _efContext.SaveChanges();
    }

    [Benchmark]
    public int EnqueueSingle_HandWritten_AdoNet()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = EnqueueSingleSql;
        AddEnqueueParams(cmd, _efBatch[0]);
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
    public int EnqueueSingle_EfCore_SaveChanges()
    {
        _efContext.ChangeTracker.Clear();
        var src = _efBatch[0];
        _efContext.Set<OutboxMessage>().Add(new OutboxMessage
        {
            Id = Guid.NewGuid(),
            MessageId = src.MessageId,
            MessageType = src.MessageType,
            SchemaVersion = src.SchemaVersion,
            ContentType = src.ContentType,
            Payload = src.Payload,
            Headers = src.Headers,
            CreatedAtUtc = src.CreatedAtUtc,
        });
        return _efContext.SaveChanges();
    }

    [Benchmark]
    public int EnqueueSingle_Dapper_ShippedProvider()
    {
        _dapperProvider.EnqueueSingleAsync(
                _conn,
                _benchTx,
                "messaging",
                _dapperBatch[0],
                _dapperSingleDelivery,
                TimeSpan.FromSeconds(30),
                CancellationToken.None)
            .GetAwaiter()
            .GetResult();
        return 1;
    }

    [Benchmark]
    public int EnqueueBatch64_HandWritten_AdoNet()
    {
        using var cmd = _conn.CreateCommand();
        var sb = new System.Text.StringBuilder(4096);
        sb.Append("INSERT INTO [messaging].[OutboxMessages] ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc]) VALUES ");
        for (var i = 0; i < _efBatch.Length; i++)
        {
            if (i > 0) sb.Append(',');
            var suffix = i.ToString(System.Globalization.CultureInfo.InvariantCulture);
            sb.Append("(@id").Append(suffix)
                .Append(",@mid").Append(suffix)
                .Append(",@mty").Append(suffix)
                .Append(",@sv").Append(suffix)
                .Append(",@ct").Append(suffix)
                .Append(",@pl").Append(suffix)
                .Append(",@hd").Append(suffix)
                .Append(",@ca").Append(suffix).Append(')');

            var m = _efBatch[i];
            AddParam(cmd, "@id" + suffix, DbType.Guid, m.Id);
            AddParam(cmd, "@mid" + suffix, DbType.String, m.MessageId);
            AddParam(cmd, "@mty" + suffix, DbType.String, m.MessageType);
            AddParam(cmd, "@sv" + suffix, DbType.Int32, m.SchemaVersion);
            AddParam(cmd, "@ct" + suffix, DbType.String, m.ContentType);
            AddParam(cmd, "@pl" + suffix, DbType.String, m.Payload);
            AddParam(cmd, "@hd" + suffix, DbType.String, m.Headers);
            AddParam(cmd, "@ca" + suffix, DbType.DateTime2, m.CreatedAtUtc);
        }

        cmd.CommandText = sb.Append(';').ToString();
        return cmd.ExecuteNonQuery();
    }

    [Benchmark]
    public int EnqueueBatch64_Dapper_CommandDefinition()
    {
        var sb = new System.Text.StringBuilder(4096);
        sb.Append("INSERT INTO [messaging].[OutboxMessages] ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc]) VALUES ");
        var dp = new DynamicParameters();
        for (var i = 0; i < _efBatch.Length; i++)
        {
            if (i > 0) sb.Append(',');
            var suffix = i.ToString(System.Globalization.CultureInfo.InvariantCulture);
            sb.Append("(@id").Append(suffix)
                .Append(",@mid").Append(suffix)
                .Append(",@mty").Append(suffix)
                .Append(",@sv").Append(suffix)
                .Append(",@ct").Append(suffix)
                .Append(",@pl").Append(suffix)
                .Append(",@hd").Append(suffix)
                .Append(",@ca").Append(suffix).Append(')');

            var m = _efBatch[i];
            dp.Add("@id" + suffix, m.Id, DbType.Guid);
            dp.Add("@mid" + suffix, m.MessageId, DbType.String, size: 128);
            dp.Add("@mty" + suffix, m.MessageType, DbType.String, size: 256);
            dp.Add("@sv" + suffix, m.SchemaVersion, DbType.Int32);
            dp.Add("@ct" + suffix, m.ContentType, DbType.String, size: 128);
            dp.Add("@pl" + suffix, m.Payload, DbType.String, size: -1);
            dp.Add("@hd" + suffix, m.Headers, DbType.String, size: -1);
            dp.Add("@ca" + suffix, m.CreatedAtUtc, DbType.DateTime2);
        }

        return _conn.Execute(new CommandDefinition(sb.Append(';').ToString(), dp));
    }

    [Benchmark]
    public int EnqueueBatch64_DapperAot() =>
        DapperAotQueries.EnqueueBatch64Aot(_conn, EnqueueSingleSql, _efBatch);

    [Benchmark]
    public int EnqueueBatch64_EfCore_SaveChanges()
    {
        _efContext.ChangeTracker.Clear();
        for (var i = 0; i < _efBatch.Length; i++)
        {
            var src = _efBatch[i];
            _efContext.Set<OutboxMessage>().Add(new OutboxMessage
            {
                Id = Guid.NewGuid(),
                MessageId = src.MessageId,
                MessageType = src.MessageType,
                SchemaVersion = src.SchemaVersion,
                ContentType = src.ContentType,
                Payload = src.Payload,
                Headers = src.Headers,
                CreatedAtUtc = src.CreatedAtUtc,
            });
        }

        return _efContext.SaveChanges();
    }

    [Benchmark]
    public int EnqueueBatch64_Dapper_ShippedProvider()
    {
        _dapperProvider.EnqueueBatchMultiRowAsync(
                _conn,
                _benchTx,
                "messaging",
                _dapperBatch,
                _dapperDeliveries,
                TimeSpan.FromSeconds(30),
                CancellationToken.None)
            .GetAwaiter()
            .GetResult();
        return _dapperBatch.Length;
    }

    [Benchmark]
    public int EnqueueBatch64_SqlCommand_DynamicParameters()
    {
        var dp = new DynamicParameters();
        var sb = new System.Text.StringBuilder(_dapperBatch.Length * 180 + 256);
        sb.Append(
            "INSERT INTO [messaging].[OutboxMessages] " +
            "([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey]) VALUES ");

        for (var i = 0; i < _dapperBatch.Length; i++)
        {
            if (i > 0) sb.Append(',');
            var s = i.ToString(System.Globalization.CultureInfo.InvariantCulture);
            sb.Append("(@id").Append(s)
                .Append(",@mid").Append(s)
                .Append(",@mty").Append(s)
                .Append(",@sv").Append(s)
                .Append(",@ct").Append(s)
                .Append(",@pl").Append(s)
                .Append(",@hd").Append(s)
                .Append(",@ca").Append(s)
                .Append(",@cid").Append(s)
                .Append(",@cau").Append(s)
                .Append(",@tp").Append(s)
                .Append(",@tid").Append(s)
                .Append(",@pk").Append(s).Append(')');

            var m = _dapperBatch[i];
            dp.Add("@id" + s, m.Id, DbType.Guid);
            dp.Add("@mid" + s, m.MessageId, DbType.String, size: 128);
            dp.Add("@mty" + s, m.MessageType, DbType.String, size: 256);
            dp.Add("@sv" + s, m.SchemaVersion, DbType.Int32);
            dp.Add("@ct" + s, m.ContentType, DbType.String, size: 128);
            dp.Add("@pl" + s, m.PayloadText, DbType.String, size: -1);
            dp.Add("@hd" + s, m.HeadersJson, DbType.String, size: -1);
            dp.Add("@ca" + s, m.CreatedAtUtc, DbType.DateTime2);
            dp.Add("@cid" + s, m.CorrelationId, DbType.String, size: 128);
            dp.Add("@cau" + s, m.CausationId, DbType.String, size: 128);
            dp.Add("@tp" + s, m.TraceParent, DbType.String, size: 256);
            dp.Add("@tid" + s, m.TenantId, DbType.String, size: 128);
            dp.Add("@pk" + s, m.PartitionKey, DbType.String, size: 256);
        }

        using var cmd = _unconnectedSqlConn.CreateCommand();
        cmd.CommandText = sb.Append(';').ToString();
        ((SqlMapper.IDynamicParameters)dp).AddParameters(cmd, _dapperIdentity);
        return cmd.Parameters.Count;
    }

    [Benchmark]
    public int EnqueueBatch64_SqlCommand_ShippedProvider()
    {
        var (sql, parameters) = SqlServerDapperPersistenceProvider.BuildBatchMessagesCommand(
            "messaging",
            _dapperBatch,
            offset: 0,
            _dapperBatch.Length,
            savepointName: "aster_0123456789abcdef01234567");

        using var cmd = _unconnectedSqlConn.CreateCommand();
        cmd.CommandText = sql;
        parameters.AddTo(cmd);
        return cmd.Parameters.Count;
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
                || b.InboxCheck_EfCore_CompiledQuery() || b.InboxCheck_EfCore_NoTracking() || b.InboxCheck_EfCore_Tracking())
            {
                throw new InvalidOperationException("InboxCheck parity mismatch.");
            }

            if (b.InboxInsert_HandWritten_AdoNet() != 1 || b.InboxInsert_Dapper() != 1
                || b.InboxInsert_DapperAot() != 1 || b.InboxInsert_EfCore_SaveChanges() != 1)
            {
                throw new InvalidOperationException("InboxInsert parity mismatch.");
            }

            if (b.EnqueueSingle_HandWritten_AdoNet() != 1 || b.EnqueueSingle_Dapper() != 1
                || b.EnqueueSingle_DapperAot() != 1 || b.EnqueueSingle_EfCore_SaveChanges() != 1
                || b.EnqueueSingle_Dapper_ShippedProvider() != 1)
            {
                throw new InvalidOperationException("EnqueueSingle parity mismatch.");
            }

            if (b.EnqueueBatch64_HandWritten_AdoNet() != 64 || b.EnqueueBatch64_Dapper_CommandDefinition() != 64
                || b.EnqueueBatch64_DapperAot() != 64 || b.EnqueueBatch64_EfCore_SaveChanges() != 64
                || b.EnqueueBatch64_Dapper_ShippedProvider() != 64
                || b.EnqueueBatch64_SqlCommand_DynamicParameters() != 64 * 13
                || b.EnqueueBatch64_SqlCommand_ShippedProvider() != (64 * 13) + 1)
            {
                throw new InvalidOperationException("EnqueueBatch64 parity mismatch.");
            }
        }
        finally
        {
            b.Cleanup();
        }
    }

    private static void AddInboxKeyParams(System.Data.Common.DbCommand cmd)
    {
        AddParam(cmd, "@consumerName", DbType.String, "ep");
        AddParam(cmd, "@transportName", DbType.String, "rabbit");
        AddParam(cmd, "@messageId", DbType.String, "m1");
    }

    private static void AddInboxValueParams(System.Data.Common.DbCommand cmd)
    {
        AddParam(cmd, "@messageType", DbType.String, "bench.order");
        AddParam(cmd, "@processedAtUtc", DbType.DateTime2, DateTime.UtcNow);
    }

    private static void AddEnqueueParams(System.Data.Common.DbCommand cmd, OutboxMessage m)
    {
        AddParam(cmd, "@id", DbType.Guid, m.Id);
        AddParam(cmd, "@messageId", DbType.String, m.MessageId);
        AddParam(cmd, "@messageType", DbType.String, m.MessageType);
        AddParam(cmd, "@schemaVersion", DbType.Int32, m.SchemaVersion);
        AddParam(cmd, "@contentType", DbType.String, m.ContentType);
        AddParam(cmd, "@payload", DbType.String, m.Payload);
        AddParam(cmd, "@headers", DbType.String, m.Headers);
        AddParam(cmd, "@createdAtUtc", DbType.DateTime2, m.CreatedAtUtc);
    }

    private sealed class CaptureIdentityParams(Action<SqlMapper.Identity> onCapture) : SqlMapper.IDynamicParameters
    {
        public void AddParameters(IDbCommand command, SqlMapper.Identity identity) => onCapture(identity);
    }

    private static void AddParam(System.Data.Common.DbCommand cmd, string name, DbType dbType, object value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.DbType = dbType;
        p.Value = value;
        cmd.Parameters.Add(p);
    }
}
