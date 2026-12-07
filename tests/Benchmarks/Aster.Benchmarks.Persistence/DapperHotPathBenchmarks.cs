using System.Buffers;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.Dapper;
using Aster.Messaging.Persistence.Dapper.PostgreSql;
using Aster.Messaging.Persistence.Dapper.SqlServer;
using Aster.Messaging.Transport;
using BenchmarkDotNet.Attributes;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Benchmarks.Persistence;

[AsterMessage("bench.hotpath.order", 1)]
public sealed record BenchHotPathOrder(string OrderId);

internal sealed class BenchNoOpTransport : IMessageTransport
{
    public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { MessagingSystem = "bench" };
    public ITransportPublisher Publisher => throw new NotSupportedException();
    public IEndpointProvisioner Provisioner => throw new NotSupportedException();
    public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
    public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) => throw new NotSupportedException();
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

internal sealed class HotPathBenchDbConnection(int claimRows = 100, int markReturnRows = 100) : DbConnection
{
    private ConnectionState _state = ConnectionState.Open;
    private string _connectionString = "Server=localhost;Database=Bench;Encrypt=True";

    [AllowNull]
    public override string ConnectionString { get => _connectionString; set => _connectionString = value ?? string.Empty; }
    public override string Database => "Bench";
    public override string DataSource => "localhost";
    public override string ServerVersion => "16.00.0000";
    public override ConnectionState State => _state;
    public int ClaimRows { get; } = claimRows;
    public int MarkReturnRows { get; } = markReturnRows;

    public override void ChangeDatabase(string databaseName) { }
    public override void Close() => _state = ConnectionState.Closed;
    public override void Open() => _state = ConnectionState.Open;
    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new HotPathTx(this, isolationLevel);
    protected override DbCommand CreateDbCommand() => new HotPathCmd(this);

    private sealed class HotPathTx(DbConnection conn, IsolationLevel level) : DbTransaction
    {
        public override IsolationLevel IsolationLevel => level;
        protected override DbConnection DbConnection => conn;
        public override void Commit() { }
        public override void Rollback() { }
    }

    private sealed class HotPathCmd(HotPathBenchDbConnection owner) : DbCommand
    {
        private readonly HotPathParamCollection _parameters = [];
        private string _commandText = string.Empty;

        [AllowNull]
        public override string CommandText { get => _commandText; set => _commandText = value ?? string.Empty; }
        public override int CommandTimeout { get; set; } = 30;
        public override CommandType CommandType { get; set; } = CommandType.Text;
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        protected override DbConnection? DbConnection { get; set; } = owner;
        protected override DbParameterCollection DbParameterCollection => _parameters;
        protected override DbTransaction? DbTransaction { get; set; }
        public override void Cancel() { }
        public override void Prepare() { }
        protected override DbParameter CreateDbParameter() => new HotPathParam();
        public override int ExecuteNonQuery() => 1;
        public override object? ExecuteScalar() =>
            _commandText.Contains("TOP (1) 1", StringComparison.Ordinal) || _commandText.Contains("LIMIT 1", StringComparison.Ordinal)
                ? null
                : 1;

        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
        {
            if (_commandText.Contains("OUTPUT inserted.Id", StringComparison.Ordinal)
                || _commandText.Contains("RETURNING d.\"Id\"", StringComparison.Ordinal))
            {
                return new HotPathGuidDataReader(owner.MarkReturnRows);
            }

            return new HotPathClaimDataReader(owner.ClaimRows);
        }
    }

    private sealed class HotPathParam : DbParameter
    {
        public override DbType DbType { get; set; }
        public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
        public override bool IsNullable { get; set; }
        [AllowNull] public override string ParameterName { get; set; } = string.Empty;
        public override int Size { get; set; }
        [AllowNull] public override string SourceColumn { get; set; } = string.Empty;
        public override bool SourceColumnNullMapping { get; set; }
        public override object? Value { get; set; }
        public override void ResetDbType() { }
    }

    private sealed class HotPathParamCollection : DbParameterCollection
    {
        private readonly List<DbParameter> _items = [];
        public override int Count => _items.Count;
        public override object SyncRoot => _items;
        public override int Add(object value) { _items.Add((DbParameter)value); return _items.Count - 1; }
        public override void AddRange(Array values) { foreach (var v in values) Add(v!); }
        public override void Clear() => _items.Clear();
        public override bool Contains(object value) => _items.Contains((DbParameter)value);
        public override bool Contains(string value) => IndexOf(value) >= 0;
        public override void CopyTo(Array array, int index) => ((ICollection)_items).CopyTo(array, index);
        public override IEnumerator GetEnumerator() => _items.GetEnumerator();
        protected override DbParameter GetParameter(int index) => _items[index];
        protected override DbParameter GetParameter(string parameterName) => _items[IndexOf(parameterName)];
        public override int IndexOf(object value) => _items.IndexOf((DbParameter)value);
        public override int IndexOf(string parameterName) => _items.FindIndex(p => string.Equals(p.ParameterName, parameterName, StringComparison.Ordinal));
        public override void Insert(int index, object value) => _items.Insert(index, (DbParameter)value);
        public override void Remove(object value) => _items.Remove((DbParameter)value);
        public override void RemoveAt(int index) => _items.RemoveAt(index);
        public override void RemoveAt(string parameterName) => RemoveAt(IndexOf(parameterName));
        protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
        protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOf(parameterName)] = value;
    }
}

internal sealed class HotPathGuidDataReader : DbDataReader
{
    private readonly Guid[] _ids;
    private int _row = -1;

    public HotPathGuidDataReader(int count)
    {
        _ids = new Guid[count];
        for (var i = 0; i < count; i++)
        {
            _ids[i] = new Guid(i + 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1);
        }
    }

    public override int FieldCount => 1;
    public override int Depth => 0;
    public override bool HasRows => _ids.Length > 0;
    public override bool IsClosed => false;
    public override int RecordsAffected => -1;
    public override object this[int ordinal] => GetGuid(0);
    public override object this[string name] => GetGuid(0);
    public override bool Read() => ++_row < _ids.Length;
    public override bool NextResult() => false;
    public override string GetName(int ordinal) => "Id";
    public override int GetOrdinal(string name) => 0;
    public override object GetValue(int ordinal) => _ids[_row];
    public override bool IsDBNull(int ordinal) => false;
    public override Guid GetGuid(int ordinal) => _ids[_row];
    public override Type GetFieldType(int ordinal) => typeof(Guid);
    public override string GetDataTypeName(int ordinal) => "uniqueidentifier";
    public override bool GetBoolean(int ordinal) => false;
    public override byte GetByte(int ordinal) => 0;
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
    public override char GetChar(int ordinal) => '\0';
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
    public override DateTime GetDateTime(int ordinal) => default;
    public override decimal GetDecimal(int ordinal) => 0;
    public override double GetDouble(int ordinal) => 0;
    public override float GetFloat(int ordinal) => 0;
    public override short GetInt16(int ordinal) => 0;
    public override int GetInt32(int ordinal) => 0;
    public override long GetInt64(int ordinal) => 0;
    public override string GetString(int ordinal) => string.Empty;
    public override int GetValues(object[] values) { values[0] = _ids[_row]; return 1; }
    public override IEnumerator GetEnumerator() => new DbEnumerator(this, false);
}

internal sealed class HotPathClaimDataReader : DbDataReader
{
    private static readonly string[] Columns =
    [
        "Id", "LeaseToken", "AttemptCount", "TransportName", "Destination", "RoutingKey",
        "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc",
        "CorrelationId", "CausationId", "TraceParent", "TenantId", "PartitionKey",
    ];
    private static readonly DateTime FixedUtc = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
    private readonly int _totalRows;
    private readonly Guid[] _ids;
    private readonly Guid[] _leases;
    private readonly string[] _msgIds;
    private int _row = -1;

    public HotPathClaimDataReader(int totalRows)
    {
        _totalRows = totalRows;
        _ids = new Guid[totalRows];
        _leases = new Guid[totalRows];
        _msgIds = new string[totalRows];
        for (var i = 0; i < totalRows; i++)
        {
            _ids[i] = new Guid(i + 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1);
            _leases[i] = new Guid(i + 1000, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2);
            _msgIds[i] = $"bench-msg-{i:D4}";
        }
    }

    public override int FieldCount => Columns.Length;
    public override int Depth => 0;
    public override bool HasRows => _totalRows > 0;
    public override bool IsClosed => false;
    public override int RecordsAffected => -1;
    public override object this[int ordinal] => GetValue(ordinal);
    public override object this[string name] => GetValue(GetOrdinal(name));
    public override bool Read() => ++_row < _totalRows;
    public override bool NextResult() => false;
    public override string GetName(int ordinal) => Columns[ordinal];
    public override int GetOrdinal(string name)
    {
        for (var i = 0; i < Columns.Length; i++)
        {
            if (string.Equals(Columns[i], name, StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }

        return -1;
    }

    public override bool IsDBNull(int ordinal) => ordinal is 5 or 14 or 15 or 16 or 17;

    public override object GetValue(int ordinal) => ordinal switch
    {
        0 => _ids[_row],
        1 => _leases[_row],
        2 => 1,
        3 => "rabbit",
        4 => "publish:bench.hotpath.order/v1",
        6 => _msgIds[_row],
        7 => "bench.hotpath.order",
        8 => 1,
        9 => "application/json",
        10 => """{"orderId":"ord-1"}""",
        11 => "{}",
        12 => FixedUtc,
        13 => "corr-1",
        _ => DBNull.Value,
    };

    public override Guid GetGuid(int ordinal) => ordinal == 0 ? _ids[_row] : _leases[_row];
    public override int GetInt32(int ordinal) => 1;
    public override long GetInt64(int ordinal) => 1;
    public override byte GetByte(int ordinal) => 0;
    public override string GetString(int ordinal) => (string)GetValue(ordinal);
    public override DateTime GetDateTime(int ordinal) => FixedUtc;
    public override bool GetBoolean(int ordinal) => false;
    public override short GetInt16(int ordinal) => 0;
    public override decimal GetDecimal(int ordinal) => 0;
    public override double GetDouble(int ordinal) => 0;
    public override float GetFloat(int ordinal) => 0;
    public override char GetChar(int ordinal) => '\0';
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
    public override Type GetFieldType(int ordinal) => ordinal switch
    {
        0 or 1 => typeof(Guid),
        2 or 8 => typeof(int),
        12 => typeof(DateTime),
        _ => typeof(string),
    };
    public override string GetDataTypeName(int ordinal) => GetFieldType(ordinal).Name;
    public override int GetValues(object[] values)
    {
        var len = Math.Min(values.Length, Columns.Length);
        for (var i = 0; i < len; i++) values[i] = GetValue(i);
        return len;
    }
    public override IEnumerator GetEnumerator() => new DbEnumerator(this, false);
}

[MemoryDiagnoser]
public class DapperSingleEnqueueBreakdownBenchmarks : IDisposable
{
    private const string PrebuiltSql = """
        DECLARE @sp nvarchar(32) = @savepointName;
        SAVE TRANSACTION @sp;
        BEGIN TRY
        INSERT INTO [messaging].[OutboxMessages] ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey]) VALUES (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);
        INSERT INTO [messaging].[OutboxDeliveries] ([Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]) SELECT v.[Id], v.[OutboxMessageId], v.[TransportName], v.[Destination], v.[RoutingKey], v.[Status], v.[AttemptCount] FROM (VALUES (0,@did0,@omid0,@tn0,@dst0,@rk0,@st0,@ac0)) AS v([_Ord], [Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]) ORDER BY v.[_Ord];
        END TRY
        BEGIN CATCH
            IF @@TRANCOUNT > 0 AND XACT_STATE() = 1
                ROLLBACK TRANSACTION @sp;
            THROW;
        END CATCH;
        """;

    private HotPathBenchDbConnection _conn = null!;
    private DbTransaction _tx = null!;
    private SqlConnection _unconnectedSqlConn = null!;
    private ServiceProvider _sqlSp = null!;
    private ServiceProvider _pgSp = null!;
    private IDapperOutboxPublisher _sqlPublisher = null!;
    private IDapperOutboxPublisher _pgPublisher = null!;
    private IMessageEnvelopeFactory _envelopeFactory = null!;
    private SqlServerDapperPersistenceProvider _sqlProvider = null!;
    private PostgreSqlDapperPersistenceProvider _pgProvider = null!;
    private OutboxMessageRecord _msg = null!;
    private OutboxDeliveryRecord[] _dels = null!;
    private BenchHotPathOrder _sampleOrder = null!;
    private SqlParameterList _prebuiltParamList = null!;
    private SqlParameter[] _reusedSqlParams = null!;
    private NpgsqlParameter[] _reusedNpgsqlParams = null!;

    [GlobalSetup]
    public void Setup()
    {
        _conn = new HotPathBenchDbConnection();
        _tx = _conn.BeginTransaction();
        _unconnectedSqlConn = new SqlConnection();
        _sampleOrder = new BenchHotPathOrder("ord-1");

        var sqlServices = new ServiceCollection();
        sqlServices.AddLogging();
        sqlServices.AddAsterMessaging(m =>
        {
            m.AddTransport<BenchNoOpTransport>("rabbit");
            m.AddMessageContract<BenchHotPathOrder>();
        });
        sqlServices.AddAsterDapperSqlServer("Server=localhost;Database=Bench;Encrypt=True", o =>
        {
            o.DefaultTransport = "rabbit";
            o.ValidateSchemaOnStartup = false;
        });
        _sqlSp = sqlServices.BuildServiceProvider();
        _sqlPublisher = _sqlSp.GetRequiredService<IDapperOutboxPublisher>();
        _envelopeFactory = _sqlSp.GetRequiredService<IMessageEnvelopeFactory>();

        var pgServices = new ServiceCollection();
        pgServices.AddLogging();
        pgServices.AddAsterMessaging(m =>
        {
            m.AddTransport<BenchNoOpTransport>("rabbit");
            m.AddMessageContract<BenchHotPathOrder>();
        });
        pgServices.AddAsterDapperPostgreSql("Host=localhost;Database=Bench;Include Error Detail=false", o =>
        {
            o.DefaultTransport = "rabbit";
            o.ValidateSchemaOnStartup = false;
        });
        _pgSp = pgServices.BuildServiceProvider();
        _pgPublisher = _pgSp.GetRequiredService<IDapperOutboxPublisher>();

        _sqlProvider = new SqlServerDapperPersistenceProvider();
        _pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions
            {
                ConnectionString = "Host=localhost;Database=Bench;Include Error Detail=false",
            }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var msgId = Guid.NewGuid();
        var utc = new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
        _msg = new OutboxMessageRecord(
            msgId,
            "bench-0001",
            "bench.hotpath.order",
            1,
            "application/json",
            utc,
            "corr-1",
            null,
            null,
            null,
            null,
            """{"x-trace":"1"}""",
            """{"orderId":"ord-1"}""");
        _dels =
        [
            new OutboxDeliveryRecord(
                Guid.NewGuid(),
                msgId,
                "rabbit",
                "publish:bench.hotpath.order/v1",
                "ord",
                0,
                0,
                null),
        ];

        _prebuiltParamList = BuildSqlParamList();
        _reusedSqlParams = CreateReusedSqlParameters();
        _reusedNpgsqlParams = CreateReusedNpgsqlParameters();
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    public void Dispose()
    {
        _pgSp?.Dispose();
        _sqlSp?.Dispose();
        _tx?.Dispose();
        _conn?.Dispose();
        _unconnectedSqlConn?.Dispose();
        GC.SuppressFinalize(this);
    }

    [Benchmark]
    public MessageEnvelope Breakdown_01_EnvelopeFactoryCreate() => _envelopeFactory.Create(_sampleOrder);

    [Benchmark]
    public string Breakdown_02_SqlBuild_And_Savepoint_Current()
    {
        var errors = new List<string>();
        SqlServerDapperPersistenceProvider.ValidateSchemaNameStatic("messaging", errors);
        var spName = DapperGuidGenerator.CreateSavepointName();
        var sb = new StringBuilder(1 * 110 + 640);
        sb.AppendLine("DECLARE @sp nvarchar(32) = @savepointName;")
            .AppendLine("SAVE TRANSACTION @sp;")
            .AppendLine("BEGIN TRY")
            .Append("INSERT INTO [messaging].[OutboxMessages] ")
            .Append("([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey]) ")
            .AppendLine("VALUES (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);");
        sb.Append("INSERT INTO [messaging].[OutboxDeliveries] ([Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]) ")
            .Append("SELECT v.[Id], v.[OutboxMessageId], v.[TransportName], v.[Destination], v.[RoutingKey], v.[Status], v.[AttemptCount] ")
            .Append("FROM (VALUES (0,@did0,@omid0,@tn0,@dst0,@rk0,@st0,@ac0)) AS v([_Ord], [Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]) ORDER BY v.[_Ord];");
        sb.AppendLine()
            .AppendLine("END TRY")
            .AppendLine("BEGIN CATCH")
            .AppendLine("    IF @@TRANCOUNT > 0 AND XACT_STATE() = 1")
            .AppendLine("        ROLLBACK TRANSACTION @sp;")
            .AppendLine("    THROW;")
            .Append("END CATCH;");
        return spName.Length > 0 ? sb.ToString() : string.Empty;
    }

    [Benchmark]
    public int Breakdown_03_ParamList_And_AddTo_Current()
    {
        var mp = BuildSqlParamList();
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = PrebuiltSql;
        mp.AddTo(cmd);
        return cmd.Parameters.Count;
    }

    [Benchmark]
    public int Breakdown_04_DapperExecute_Prebuilt() =>
        _conn.ExecuteAsync(new CommandDefinition(PrebuiltSql, _prebuiltParamList, _tx, 30, cancellationToken: CancellationToken.None))
            .GetAwaiter().GetResult();

    [Benchmark]
    public int Breakdown_05_SqlServer_Provider_Shipped()
    {
        _sqlProvider.EnqueueSingleAsync(_conn, _tx, "messaging", _msg, _dels, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();
        return 1;
    }

    [Benchmark]
    public int Breakdown_06_PostgreSql_Provider_Shipped()
    {
        _pgProvider.EnqueueSingleAsync(_conn, _tx, "messaging", _msg, _dels, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();
        return 1;
    }

    [Benchmark]
    public int Breakdown_07_Publisher_EndToEnd_SqlServer()
    {
        _sqlPublisher.EnqueueAsync(_conn, _tx, _sampleOrder).GetAwaiter().GetResult();
        return 1;
    }

    [Benchmark]
    public int Breakdown_08_Publisher_EndToEnd_PostgreSql()
    {
        _pgPublisher.EnqueueAsync(_conn, _tx, _sampleOrder).GetAwaiter().GetResult();
        return 1;
    }

    [Benchmark]
    public int Breakdown_09_SqlCommand_FreshParams_21()
    {
        using var cmd = _unconnectedSqlConn.CreateCommand();
        cmd.CommandText = PrebuiltSql;
        var mp = BuildSqlParamList();
        mp.AddTo(cmd);
        return cmd.Parameters.Count;
    }

    [Benchmark]
    public int Breakdown_10_SqlCommand_ReusedParams_21()
    {
        using var cmd = _unconnectedSqlConn.CreateCommand();
        cmd.CommandText = PrebuiltSql;
        var ps = cmd.Parameters;
        try
        {
            PopulateReusedSqlParameters(_reusedSqlParams, _msg, _dels[0]);
            for (var i = 0; i < _reusedSqlParams.Length; i++)
            {
                ps.Add(_reusedSqlParams[i]);
            }

            return ps.Count;
        }
        finally
        {
            ps.Clear();
        }
    }

    [Benchmark]
    public int Breakdown_11_NpgsqlCommand_FreshParams_19()
    {
        using var cmd = new NpgsqlCommand(PrebuiltSql);
        var dp = BuildNpgsqlParamList();
        dp.AddTo(cmd);
        return cmd.Parameters.Count;
    }

    [Benchmark]
    public int Breakdown_12_NpgsqlCommand_ReusedParams_19()
    {
        using var cmd = new NpgsqlCommand(PrebuiltSql);
        var ps = cmd.Parameters;
        try
        {
            PopulateReusedNpgsqlParameters(_reusedNpgsqlParams, _msg, _dels[0]);
            for (var i = 0; i < _reusedNpgsqlParams.Length; i++)
            {
                ps.Add(_reusedNpgsqlParams[i]);
            }

            return ps.Count;
        }
        finally
        {
            ps.Clear();
        }
    }

    private SqlParameterList BuildSqlParamList()
    {
        var mp = new SqlParameterList(21);
        mp.AddNVarChar("@savepointName", "aster_0123456789abcdef01234567", 32);
        mp.AddGuid("@Id", _msg.Id);
        mp.AddNVarChar("@MessageId", _msg.MessageId, 128);
        mp.AddNVarChar("@MessageType", _msg.MessageType, 256);
        mp.AddInt32("@SchemaVersion", _msg.SchemaVersion);
        mp.AddNVarChar("@ContentType", _msg.ContentType, 128);
        mp.AddNVarChar("@Payload", _msg.PayloadText, -1);
        mp.AddNVarChar("@Headers", _msg.HeadersJson, -1);
        mp.AddDateTime2("@CreatedAtUtc", _msg.CreatedAtUtc);
        mp.AddNVarChar("@CorrelationId", _msg.CorrelationId, 128);
        mp.AddNVarChar("@CausationId", _msg.CausationId, 128);
        mp.AddNVarChar("@TraceParent", _msg.TraceParent, 256);
        mp.AddNVarChar("@TenantId", _msg.TenantId, 128);
        mp.AddNVarChar("@PartitionKey", _msg.PartitionKey, 256);
        var d = _dels[0];
        mp.AddGuid("@did0", d.Id);
        mp.AddGuid("@omid0", d.OutboxMessageId);
        mp.AddNVarChar("@tn0", d.TransportName, 128);
        mp.AddNVarChar("@dst0", d.Destination, 512);
        mp.AddNVarChar("@rk0", d.RoutingKey, 256);
        mp.AddByte("@st0", d.Status);
        mp.AddInt32("@ac0", d.AttemptCount);
        return mp;
    }

    private NpgsqlParameterList BuildNpgsqlParamList()
    {
        var dp = new NpgsqlParameterList(19);
        dp.AddUuid("@Id", _msg.Id);
        dp.AddText("@MessageId", _msg.MessageId);
        dp.AddText("@MessageType", _msg.MessageType);
        dp.AddInteger("@SchemaVersion", _msg.SchemaVersion);
        dp.AddText("@ContentType", _msg.ContentType);
        dp.AddText("@Payload", _msg.PayloadText);
        dp.AddText("@Headers", _msg.HeadersJson);
        dp.AddTimestampTz("@CreatedAtUtc", _msg.CreatedAtUtc);
        dp.AddText("@CorrelationId", _msg.CorrelationId);
        dp.AddText("@CausationId", _msg.CausationId);
        dp.AddText("@TraceParent", _msg.TraceParent);
        dp.AddText("@TenantId", _msg.TenantId);
        dp.AddText("@PartitionKey", _msg.PartitionKey);
        var d = _dels[0];
        dp.AddUuid("@did0", d.Id);
        dp.AddText("@tn0", d.TransportName);
        dp.AddText("@dst0", d.Destination);
        dp.AddText("@rk0", d.RoutingKey);
        dp.AddSmallint("@st0", d.Status);
        dp.AddInteger("@ac0", d.AttemptCount);
        return dp;
    }

    private static SqlParameter[] CreateReusedSqlParameters() =>
    [
        new SqlParameter("@savepointName", SqlDbType.NVarChar, 32),
        new SqlParameter("@Id", SqlDbType.UniqueIdentifier),
        new SqlParameter("@MessageId", SqlDbType.NVarChar, 128),
        new SqlParameter("@MessageType", SqlDbType.NVarChar, 256),
        new SqlParameter("@SchemaVersion", SqlDbType.Int),
        new SqlParameter("@ContentType", SqlDbType.NVarChar, 128),
        new SqlParameter("@Payload", SqlDbType.NVarChar, -1),
        new SqlParameter("@Headers", SqlDbType.NVarChar, -1),
        new SqlParameter("@CreatedAtUtc", SqlDbType.DateTime2),
        new SqlParameter("@CorrelationId", SqlDbType.NVarChar, 128),
        new SqlParameter("@CausationId", SqlDbType.NVarChar, 128),
        new SqlParameter("@TraceParent", SqlDbType.NVarChar, 256),
        new SqlParameter("@TenantId", SqlDbType.NVarChar, 128),
        new SqlParameter("@PartitionKey", SqlDbType.NVarChar, 256),
        new SqlParameter("@did0", SqlDbType.UniqueIdentifier),
        new SqlParameter("@omid0", SqlDbType.UniqueIdentifier),
        new SqlParameter("@tn0", SqlDbType.NVarChar, 128),
        new SqlParameter("@dst0", SqlDbType.NVarChar, 512),
        new SqlParameter("@rk0", SqlDbType.NVarChar, 256),
        new SqlParameter("@st0", SqlDbType.TinyInt),
        new SqlParameter("@ac0", SqlDbType.Int),
    ];

    private static void PopulateReusedSqlParameters(SqlParameter[] ps, OutboxMessageRecord m, OutboxDeliveryRecord d)
    {
        ps[0].Value = "aster_0123456789abcdef01234567";
        ps[1].Value = m.Id;
        ps[2].Value = m.MessageId;
        ps[3].Value = m.MessageType;
        ps[4].Value = m.SchemaVersion;
        ps[5].Value = m.ContentType;
        ps[6].Value = m.PayloadText;
        ps[7].Value = m.HeadersJson;
        ps[8].Value = m.CreatedAtUtc;
        ps[9].Value = (object?)m.CorrelationId ?? DBNull.Value;
        ps[10].Value = (object?)m.CausationId ?? DBNull.Value;
        ps[11].Value = (object?)m.TraceParent ?? DBNull.Value;
        ps[12].Value = (object?)m.TenantId ?? DBNull.Value;
        ps[13].Value = (object?)m.PartitionKey ?? DBNull.Value;
        ps[14].Value = d.Id;
        ps[15].Value = d.OutboxMessageId;
        ps[16].Value = d.TransportName;
        ps[17].Value = d.Destination;
        ps[18].Value = (object?)d.RoutingKey ?? DBNull.Value;
        ps[19].Value = d.Status;
        ps[20].Value = d.AttemptCount;
    }

    private static NpgsqlParameter[] CreateReusedNpgsqlParameters() =>
    [
        new NpgsqlParameter("@Id", NpgsqlDbType.Uuid),
        new NpgsqlParameter("@MessageId", NpgsqlDbType.Text),
        new NpgsqlParameter("@MessageType", NpgsqlDbType.Text),
        new NpgsqlParameter("@SchemaVersion", NpgsqlDbType.Integer),
        new NpgsqlParameter("@ContentType", NpgsqlDbType.Text),
        new NpgsqlParameter("@Payload", NpgsqlDbType.Text),
        new NpgsqlParameter("@Headers", NpgsqlDbType.Text),
        new NpgsqlParameter("@CreatedAtUtc", NpgsqlDbType.TimestampTz),
        new NpgsqlParameter("@CorrelationId", NpgsqlDbType.Text),
        new NpgsqlParameter("@CausationId", NpgsqlDbType.Text),
        new NpgsqlParameter("@TraceParent", NpgsqlDbType.Text),
        new NpgsqlParameter("@TenantId", NpgsqlDbType.Text),
        new NpgsqlParameter("@PartitionKey", NpgsqlDbType.Text),
        new NpgsqlParameter("@did0", NpgsqlDbType.Uuid),
        new NpgsqlParameter("@tn0", NpgsqlDbType.Text),
        new NpgsqlParameter("@dst0", NpgsqlDbType.Text),
        new NpgsqlParameter("@rk0", NpgsqlDbType.Text),
        new NpgsqlParameter("@st0", NpgsqlDbType.Smallint),
        new NpgsqlParameter("@ac0", NpgsqlDbType.Integer),
    ];

    private static void PopulateReusedNpgsqlParameters(NpgsqlParameter[] ps, OutboxMessageRecord m, OutboxDeliveryRecord d)
    {
        ps[0].Value = m.Id;
        ps[1].Value = m.MessageId;
        ps[2].Value = m.MessageType;
        ps[3].Value = m.SchemaVersion;
        ps[4].Value = m.ContentType;
        ps[5].Value = m.PayloadText;
        ps[6].Value = m.HeadersJson;
        ps[7].Value = m.CreatedAtUtc;
        ps[8].Value = (object?)m.CorrelationId ?? DBNull.Value;
        ps[9].Value = (object?)m.CausationId ?? DBNull.Value;
        ps[10].Value = (object?)m.TraceParent ?? DBNull.Value;
        ps[11].Value = (object?)m.TenantId ?? DBNull.Value;
        ps[12].Value = (object?)m.PartitionKey ?? DBNull.Value;
        ps[13].Value = d.Id;
        ps[14].Value = d.TransportName;
        ps[15].Value = d.Destination;
        ps[16].Value = (object?)d.RoutingKey ?? DBNull.Value;
        ps[17].Value = (short)d.Status;
        ps[18].Value = d.AttemptCount;
    }
}

[MemoryDiagnoser]
public class DapperCandidateBenchmarks : IDisposable
{
    private const string SqlClaimSqlCached = """
        SET NOCOUNT ON;
        DECLARE @now datetime2(7) = SYSUTCDATETIME();
        DECLARE @leaseUntil datetime2(7) = DATEADD(second, @leaseSec, DATEADD(millisecond, @leaseMs, @now));
        DECLARE @claimed TABLE (Id uniqueidentifier NOT NULL, LeaseToken uniqueidentifier NOT NULL, AttemptCount int NOT NULL, TransportName nvarchar(128) NOT NULL, Destination nvarchar(512) NOT NULL, RoutingKey nvarchar(256) NULL, OutboxMessageId uniqueidentifier NOT NULL, NextAttemptAtUtc datetime2(7) NOT NULL, CreatedAtUtc datetime2(7) NOT NULL, Sequence bigint NOT NULL);
        WITH c AS (SELECT TOP (@batch) d.Id, d.Status, d.LeaseToken, d.LeaseUntilUtc, d.NextAttemptAtUtc, d.CreatedAtUtc, d.Sequence, d.AttemptCount, d.TransportName, d.Destination, d.RoutingKey, d.OutboxMessageId FROM [messaging].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Claim), UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK) WHERE d.Status < 2 AND d.NextAttemptAtUtc <= @now AND d.TransportName IN (@t0) ORDER BY d.NextAttemptAtUtc, d.CreatedAtUtc, d.Sequence)
        UPDATE c SET Status = 1, LeaseToken = NEWID(), LeaseUntilUtc = @leaseUntil, NextAttemptAtUtc = @leaseUntil, AttemptCount = AttemptCount + 1 OUTPUT inserted.Id, inserted.LeaseToken, inserted.AttemptCount, inserted.TransportName, inserted.Destination, inserted.RoutingKey, inserted.OutboxMessageId, deleted.NextAttemptAtUtc, inserted.CreatedAtUtc, inserted.Sequence INTO @claimed (Id, LeaseToken, AttemptCount, TransportName, Destination, RoutingKey, OutboxMessageId, NextAttemptAtUtc, CreatedAtUtc, Sequence);
        SELECT cl.Id, cl.LeaseToken, cl.AttemptCount, cl.TransportName, cl.Destination, cl.RoutingKey, m.MessageId, m.MessageType, m.SchemaVersion, m.ContentType, m.Payload, m.Headers, m.CreatedAtUtc, m.CorrelationId, m.CausationId, m.TraceParent, m.TenantId, m.PartitionKey FROM @claimed cl LEFT JOIN [messaging].[OutboxMessages] m ON m.Id = cl.OutboxMessageId ORDER BY cl.NextAttemptAtUtc, cl.CreatedAtUtc, cl.Sequence, cl.Id;
        """;

    private const string SqlMark128Cached = "UPDATE d SET Status = 2 OUTPUT inserted.Id FROM [messaging].[OutboxDeliveries] d WHERE d.Status = 1;";
    private const string SqlInboxCheckCached = "SELECT TOP (1) 1 FROM [messaging].[InboxMessages] WHERE [ConsumerName] = @consumerName AND [TransportName] = @transportName AND [MessageId] = @messageId;";
    private const string SqlInboxInsertCached = "INSERT INTO [messaging].[InboxMessages] ([ConsumerName], [TransportName], [MessageId], [MessageType], [ProcessedAtUtc]) OUTPUT 1 SELECT @consumerName, @transportName, @messageId, @messageType, @processedAtUtc WHERE NOT EXISTS (SELECT 1 FROM [messaging].[InboxMessages] WHERE [ConsumerName] = @consumerName AND [TransportName] = @transportName AND [MessageId] = @messageId);";
    private const string SqlRescheduleCached = "UPDATE [messaging].[OutboxDeliveries] SET Status = 0, NextAttemptAtUtc = DATEADD(second, @delaySec, DATEADD(millisecond, @delayMs, SYSUTCDATETIME())), LeaseToken = NULL, LeaseUntilUtc = NULL, LastError = @error WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;";

    private const string PgInboxCheckCached = "SELECT 1 FROM \"messaging\".\"InboxMessages\" WHERE \"ConsumerName\" = @consumerName AND \"TransportName\" = @transportName AND \"MessageId\" = @messageId LIMIT 1;";
    private const string PgInboxInsertCached = "INSERT INTO \"messaging\".\"InboxMessages\" (\"ConsumerName\", \"TransportName\", \"MessageId\", \"MessageType\", \"ProcessedAtUtc\") VALUES (@consumerName, @transportName, @messageId, @messageType, @processedAtUtc) ON CONFLICT (\"ConsumerName\", \"TransportName\", \"MessageId\") DO NOTHING RETURNING 1;";
    private const string PgRescheduleCached = "UPDATE \"messaging\".\"OutboxDeliveries\" SET \"Status\" = 0, \"NextAttemptAtUtc\" = now() + CAST(@delay AS interval), \"LeaseToken\" = NULL, \"LeaseUntilUtc\" = NULL, \"LastError\" = @error WHERE \"Id\" = @id AND \"LeaseToken\" = @leaseToken AND \"Status\" = 1;";

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = FrozenDictionary<string, string>.Empty;
    private static readonly string[] MarkIdNames = Enumerable.Range(0, 128).Select(i => $"@i{i}").ToArray();
    private static readonly string[] MarkTokenNames = Enumerable.Range(0, 128).Select(i => $"@t{i}").ToArray();

    private HotPathBenchDbConnection _conn = null!;
    private DbTransaction _tx = null!;
    private SqlServerDapperPersistenceProvider _sqlProvider = null!;
    private PostgreSqlDapperPersistenceProvider _pgProvider = null!;
    private OutboxLeaseRef[] _leaseRefs100 = null!;
    private string[] _transports = null!;
    private InboxInsertRecord _inboxRecord = null!;
    private Guid _deliveryId;
    private Guid _leaseToken;

    [GlobalSetup]
    public void Setup()
    {
        _conn = new HotPathBenchDbConnection(claimRows: 100, markReturnRows: 100);
        _tx = _conn.BeginTransaction();
        _sqlProvider = new SqlServerDapperPersistenceProvider();
        _pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions
            {
                ConnectionString = "Host=localhost;Database=Bench;Include Error Detail=false",
            }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);
        _leaseRefs100 = Enumerable.Range(0, 100)
            .Select(i => new OutboxLeaseRef(new Guid(i + 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1), Guid.NewGuid()))
            .ToArray();
        _transports = ["rabbit"];
        _inboxRecord = new InboxInsertRecord("ep", "rabbit", "msg-1", "bench.hotpath.order", new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc));
        _deliveryId = Guid.NewGuid();
        _leaseToken = Guid.NewGuid();
    }

    [GlobalCleanup]
    public void Cleanup() => Dispose();

    public void Dispose()
    {
        _tx?.Dispose();
        _conn?.Dispose();
        GC.SuppressFinalize(this);
    }

    // (a) Claim 100 rows
    [Benchmark]
    public int Claim100_SqlServer_Shipped() =>
        _sqlProvider.ClaimAsync(_conn, "messaging", 100, TimeSpan.FromSeconds(30), _transports, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult().Count;

    [Benchmark]
    public int Claim100_SqlServer_AdoCandidate()
    {
        using var tx = _conn.BeginTransaction(IsolationLevel.ReadCommitted);
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = SqlClaimSqlCached;
        cmd.Transaction = tx;
        cmd.CommandTimeout = 30;
        AddParam(cmd, "@batch", DbType.Int32, 100);
        AddParam(cmd, "@leaseSec", DbType.Int32, 30);
        AddParam(cmd, "@leaseMs", DbType.Int32, 0);
        AddParam(cmd, "@t0", DbType.String, _transports[0], 128);

        var claimed = new List<ClaimedOutboxDelivery>(100);
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var id = reader.GetGuid(0);
            var leaseToken = reader.GetGuid(1);
            var attemptCount = reader.GetInt32(2);
            var transport = reader.GetString(3);
            var destination = reader.GetString(4);
            var routingKey = reader.IsDBNull(5) ? null : reader.GetString(5);
            var messageId = reader.IsDBNull(6) ? null : reader.GetString(6);
            var messageType = reader.IsDBNull(7) ? null : reader.GetString(7);
            int? schemaVersion = reader.IsDBNull(8) ? null : reader.GetInt32(8);
            var contentType = reader.IsDBNull(9) ? null : reader.GetString(9);
            var payload = reader.IsDBNull(10) ? null : reader.GetString(10);
            var headersJson = reader.IsDBNull(11) ? null : reader.GetString(11);
            DateTime? createdAtUtc = reader.IsDBNull(12) ? null : reader.GetDateTime(12);
            var corrId = reader.IsDBNull(13) ? null : reader.GetString(13);
            var causId = reader.IsDBNull(14) ? null : reader.GetString(14);
            var traceParent = reader.IsDBNull(15) ? null : reader.GetString(15);
            var tenantId = reader.IsDBNull(16) ? null : reader.GetString(16);
            var partKey = reader.IsDBNull(17) ? null : reader.GetString(17);

            var envelope = new MessageEnvelope(
                messageId!,
                messageType!,
                schemaVersion!.Value,
                contentType!,
                DapperEnvelopeMapper.EnsureUtcOffset(createdAtUtc!.Value),
                corrId,
                causId,
                traceParent,
                tenantId,
                partKey,
                string.Equals(headersJson, "{}", StringComparison.Ordinal) ? EmptyHeaders : DapperEnvelopeMapper.DeserializeHeaders(headersJson!),
                DapperEnvelopeMapper.DecodePayload(payload!));

            claimed.Add(new ClaimedOutboxDelivery(id, leaseToken, attemptCount, transport, destination, routingKey, envelope));
        }

        tx.Commit();
        return claimed.Count;
    }

    [Benchmark]
    public int Claim100_PostgreSql_Shipped() =>
        _pgProvider.ClaimAsync(_conn, "messaging", 100, TimeSpan.FromSeconds(30), _transports, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult().Count;

    [Benchmark]
    public int Claim100_PostgreSql_AdoCandidate() => Claim100_SqlServer_AdoCandidate();

    // (b) MarkPublishedBatch 100 rows
    [Benchmark]
    public int MarkPublishedBatch100_SqlServer_Shipped() =>
        _sqlProvider.MarkPublishedBatchAsync(_conn, "messaging", _leaseRefs100, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult().Count;

    [Benchmark]
    public int MarkPublishedBatch100_SqlServer_AdoCandidate()
    {
        const int chunkCount = 100;
        const int bucket = 128;
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = SqlMark128Cached;
        cmd.CommandTimeout = 30;
        for (var i = 0; i < bucket; i++)
        {
            if (i < chunkCount)
            {
                var item = _leaseRefs100[i];
                AddParam(cmd, MarkIdNames[i], DbType.Guid, item.DeliveryId);
                AddParam(cmd, MarkTokenNames[i], DbType.Guid, item.LeaseToken);
            }
            else
            {
                AddParam(cmd, MarkIdNames[i], DbType.Guid, Guid.Empty);
                AddParam(cmd, MarkTokenNames[i], DbType.Guid, Guid.Empty);
            }
        }

        var updatedCount = 0;
        var rented = ArrayPool<Guid>.Shared.Rent(chunkCount);
        try
        {
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                if (updatedCount < chunkCount)
                {
                    rented[updatedCount++] = reader.GetGuid(0);
                }
            }

            if (updatedCount == chunkCount)
            {
                return 0;
            }

            var set = new HashSet<Guid>(updatedCount);
            for (var i = 0; i < updatedCount; i++) set.Add(rented[i]);
            var lostCount = 0;
            for (var i = 0; i < chunkCount; i++)
            {
                if (!set.Contains(_leaseRefs100[i].DeliveryId)) lostCount++;
            }

            return lostCount;
        }
        finally
        {
            ArrayPool<Guid>.Shared.Return(rented);
        }
    }

    [Benchmark]
    public int MarkPublishedBatch100_PostgreSql_Shipped() =>
        _pgProvider.MarkPublishedBatchAsync(_conn, "messaging", _leaseRefs100, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult().Count;

    [Benchmark]
    public int MarkPublishedBatch100_PostgreSql_AdoCandidate() => MarkPublishedBatch100_SqlServer_AdoCandidate();

    // (c) Inbox Check + InsertFirst
    [Benchmark]
    public bool InboxCheck_SqlServer_Shipped() =>
        _sqlProvider.ExistsInboxAsync(_conn, null, "messaging", "ep", "rabbit", "msg-1", TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();

    [Benchmark]
    public bool InboxCheck_SqlServer_AdoCandidate()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = SqlInboxCheckCached;
        cmd.CommandTimeout = 30;
        AddParam(cmd, "@consumerName", DbType.String, "ep", 200);
        AddParam(cmd, "@transportName", DbType.String, "rabbit", 128);
        AddParam(cmd, "@messageId", DbType.String, "msg-1", 128);
        var res = cmd.ExecuteScalar();
        return res is not null and not DBNull;
    }

    [Benchmark]
    public bool InboxInsert_SqlServer_Shipped() =>
        _sqlProvider.TryInsertInboxFirstAsync(_conn, _tx, "messaging", _inboxRecord, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();

    [Benchmark]
    public bool InboxInsert_SqlServer_AdoCandidate()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = SqlInboxInsertCached;
        cmd.Transaction = _tx;
        cmd.CommandTimeout = 30;
        AddParam(cmd, "@consumerName", DbType.String, _inboxRecord.ConsumerName, 200);
        AddParam(cmd, "@transportName", DbType.String, _inboxRecord.TransportName, 128);
        AddParam(cmd, "@messageId", DbType.String, _inboxRecord.MessageId, 128);
        AddParam(cmd, "@messageType", DbType.String, _inboxRecord.MessageType, 256);
        AddParam(cmd, "@processedAtUtc", DbType.DateTime2, _inboxRecord.ProcessedAtUtc);
        var res = cmd.ExecuteScalar();
        return res is not null and not DBNull;
    }

    [Benchmark]
    public bool InboxCheck_PostgreSql_Shipped() =>
        _pgProvider.ExistsInboxAsync(_conn, null, "messaging", "ep", "rabbit", "msg-1", TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();

    [Benchmark]
    public bool InboxCheck_PostgreSql_AdoCandidate()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = PgInboxCheckCached;
        cmd.CommandTimeout = 30;
        AddParam(cmd, "@consumerName", DbType.String, "ep");
        AddParam(cmd, "@transportName", DbType.String, "rabbit");
        AddParam(cmd, "@messageId", DbType.String, "msg-1");
        var res = cmd.ExecuteScalar();
        return res is not null and not DBNull;
    }

    [Benchmark]
    public bool InboxInsert_PostgreSql_Shipped() =>
        _pgProvider.TryInsertInboxFirstAsync(_conn, _tx, "messaging", _inboxRecord, TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();

    [Benchmark]
    public bool InboxInsert_PostgreSql_AdoCandidate()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = PgInboxInsertCached;
        cmd.Transaction = _tx;
        cmd.CommandTimeout = 30;
        AddParam(cmd, "@consumerName", DbType.String, _inboxRecord.ConsumerName);
        AddParam(cmd, "@transportName", DbType.String, _inboxRecord.TransportName);
        AddParam(cmd, "@messageId", DbType.String, _inboxRecord.MessageId);
        AddParam(cmd, "@messageType", DbType.String, _inboxRecord.MessageType);
        AddParam(cmd, "@processedAtUtc", DbType.DateTime, _inboxRecord.ProcessedAtUtc);
        var res = cmd.ExecuteScalar();
        return res is not null and not DBNull;
    }

    // (d) Reschedule
    [Benchmark]
    public bool Reschedule_SqlServer_Shipped() =>
        _sqlProvider.RescheduleAsync(_conn, "messaging", _deliveryId, _leaseToken, TimeSpan.FromSeconds(15), "transient err", TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();

    [Benchmark]
    public bool Reschedule_SqlServer_AdoCandidate()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = SqlRescheduleCached;
        cmd.CommandTimeout = 30;
        AddParam(cmd, "@id", DbType.Guid, _deliveryId);
        AddParam(cmd, "@leaseToken", DbType.Guid, _leaseToken);
        AddParam(cmd, "@delaySec", DbType.Int32, 15);
        AddParam(cmd, "@delayMs", DbType.Int32, 0);
        AddParam(cmd, "@error", DbType.String, "transient err", 4000);
        return cmd.ExecuteNonQuery() == 1;
    }

    [Benchmark]
    public bool Reschedule_PostgreSql_Shipped() =>
        _pgProvider.RescheduleAsync(_conn, "messaging", _deliveryId, _leaseToken, TimeSpan.FromSeconds(15), "transient err", TimeSpan.FromSeconds(30), CancellationToken.None)
            .GetAwaiter().GetResult();

    [Benchmark]
    public bool Reschedule_PostgreSql_AdoCandidate()
    {
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = PgRescheduleCached;
        cmd.CommandTimeout = 30;
        AddParam(cmd, "@id", DbType.Guid, _deliveryId);
        AddParam(cmd, "@leaseToken", DbType.Guid, _leaseToken);
        AddParam(cmd, "@error", DbType.String, "transient err");
        AddParam(cmd, "@delay", DbType.String, "0 days 00:00:15.000000");
        return cmd.ExecuteNonQuery() == 1;
    }

    internal static void VerifyParity()
    {
        using var b = new DapperCandidateBenchmarks();
        b.Setup();
        if (b.Claim100_SqlServer_Shipped() != 100 || b.Claim100_SqlServer_AdoCandidate() != 100
            || b.Claim100_PostgreSql_Shipped() != 100 || b.Claim100_PostgreSql_AdoCandidate() != 100)
        {
            throw new InvalidOperationException("DapperCandidateBenchmarks Claim100 parity failed.");
        }

        if (b.MarkPublishedBatch100_SqlServer_Shipped() != 0 || b.MarkPublishedBatch100_SqlServer_AdoCandidate() != 0
            || b.MarkPublishedBatch100_PostgreSql_Shipped() != 0 || b.MarkPublishedBatch100_PostgreSql_AdoCandidate() != 0)
        {
            throw new InvalidOperationException("DapperCandidateBenchmarks MarkPublishedBatch100 parity failed.");
        }

        if (b.InboxCheck_SqlServer_Shipped() || b.InboxCheck_SqlServer_AdoCandidate()
            || !b.InboxInsert_SqlServer_Shipped() || !b.InboxInsert_SqlServer_AdoCandidate()
            || b.InboxCheck_PostgreSql_Shipped() || b.InboxCheck_PostgreSql_AdoCandidate()
            || !b.InboxInsert_PostgreSql_Shipped() || !b.InboxInsert_PostgreSql_AdoCandidate())
        {
            throw new InvalidOperationException("DapperCandidateBenchmarks Inbox parity failed.");
        }

        if (!b.Reschedule_SqlServer_Shipped() || !b.Reschedule_SqlServer_AdoCandidate()
            || !b.Reschedule_PostgreSql_Shipped() || !b.Reschedule_PostgreSql_AdoCandidate())
        {
            throw new InvalidOperationException("DapperCandidateBenchmarks Reschedule parity failed.");
        }

        using var s = new DapperSingleEnqueueBreakdownBenchmarks();
        s.Setup();
        if (s.Breakdown_05_SqlServer_Provider_Shipped() != 1
            || s.Breakdown_06_PostgreSql_Provider_Shipped() != 1
            || s.Breakdown_07_Publisher_EndToEnd_SqlServer() != 1
            || s.Breakdown_08_Publisher_EndToEnd_PostgreSql() != 1
            || s.Breakdown_10_SqlCommand_ReusedParams_21() != 21
            || s.Breakdown_12_NpgsqlCommand_ReusedParams_19() != 19)
        {
            throw new InvalidOperationException("DapperSingleEnqueueBreakdownBenchmarks parity failed.");
        }
    }

    private static void AddParam(DbCommand cmd, string name, DbType dbType, object value, int size = 0)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.DbType = dbType;
        if (size != 0)
        {
            p.Size = size;
        }

        p.Value = value;
        cmd.Parameters.Add(p);
    }
}
