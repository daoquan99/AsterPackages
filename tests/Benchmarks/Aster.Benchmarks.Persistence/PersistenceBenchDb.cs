using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;

namespace Aster.Benchmarks.Persistence;

public sealed class BenchClaimRow
{
    public Guid Id { get; set; }
    public Guid LeaseToken { get; set; }
    public int AttemptCount { get; set; }
    public string TransportName { get; set; } = string.Empty;
    public string Destination { get; set; } = string.Empty;
    public string? RoutingKey { get; set; }
    public string MessageId { get; set; } = string.Empty;
    public string MessageType { get; set; } = string.Empty;
    public int SchemaVersion { get; set; }
    public string ContentType { get; set; } = string.Empty;
    public string Payload { get; set; } = string.Empty;
    public string Headers { get; set; } = "{}";
    public DateTime CreatedAtUtc { get; set; }
}

internal sealed class BenchDbConnection(int claimBatchRows) : DbConnection
{
    private ConnectionState _state = ConnectionState.Open;
    private string _connectionString = "Server=localhost;Database=Bench;Encrypt=True";

    [AllowNull]
    public override string ConnectionString
    {
        get => _connectionString;
        set => _connectionString = value ?? string.Empty;
    }

    public override string Database => "Bench";
    public override string DataSource => "localhost";
    public override string ServerVersion => "16.00.0000";
    public override ConnectionState State => _state;

    public int ClaimBatchRows { get; } = claimBatchRows;

    public override void ChangeDatabase(string databaseName) { }
    public override void Close() => _state = ConnectionState.Closed;
    public override void Open() => _state = ConnectionState.Open;
    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new BenchDbTransaction(this, isolationLevel);
    protected override DbCommand CreateDbCommand() => new BenchDbCommand(this);
}

internal sealed class BenchDbTransaction(DbConnection connection, IsolationLevel isolationLevel) : DbTransaction
{
    public override IsolationLevel IsolationLevel => isolationLevel;
    protected override DbConnection DbConnection => connection;
    public override void Commit() { }
    public override void Rollback() { }
}

internal sealed class BenchDbCommand(BenchDbConnection owner) : DbCommand
{
    private readonly BenchParameterCollection _parameters = [];
    private string _commandText = string.Empty;

    [AllowNull]
    public override string CommandText
    {
        get => _commandText;
        set => _commandText = value ?? string.Empty;
    }

    public override int CommandTimeout { get; set; } = 30;
    public override CommandType CommandType { get; set; } = CommandType.Text;
    public override bool DesignTimeVisible { get; set; }
    public override UpdateRowSource UpdatedRowSource { get; set; }
    protected override DbConnection? DbConnection { get; set; } = owner;
    protected override DbParameterCollection DbParameterCollection => _parameters;
    protected override DbTransaction? DbTransaction { get; set; }

    public override void Cancel() { }
    public override int ExecuteNonQuery() => 1;
    public override object? ExecuteScalar()
    {
        // Inbox check returns null (not yet seen); insert returns 1.
        return _commandText.Contains("INSERT INTO", StringComparison.OrdinalIgnoreCase)
            ? 1
            : null;
    }

    public override void Prepare() { }
    protected override DbParameter CreateDbParameter() => new BenchParameter();

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        if (_commandText.Contains("MERGE", StringComparison.OrdinalIgnoreCase)
            || _commandText.Contains("INSERT INTO", StringComparison.OrdinalIgnoreCase))
        {
            return new BenchScalarRowReader(1);
        }

        if (_commandText.Contains("InboxMessages", StringComparison.OrdinalIgnoreCase))
        {
            return new BenchEmptyBooleanReader();
        }

        var isEfEntityOnly = _commandText.Contains("[o].[DeadLetteredAtUtc]", StringComparison.Ordinal)
            && !_commandText.Contains("[OutboxMessages]", StringComparison.Ordinal);
        return new BenchClaimDataReader(owner.ClaimBatchRows, isEfEntityProjection: isEfEntityOnly);
    }

    private sealed class BenchParameter : DbParameter
    {
        public override DbType DbType { get; set; }
        public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
        public override bool IsNullable { get; set; }
        [AllowNull]
        public override string ParameterName { get; set; } = string.Empty;
        public override int Size { get; set; }
        [AllowNull]
        public override string SourceColumn { get; set; } = string.Empty;
        public override bool SourceColumnNullMapping { get; set; }
        public override object? Value { get; set; }
        public override void ResetDbType() { }
    }

    private sealed class BenchParameterCollection : DbParameterCollection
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

internal sealed class BenchEmptyBooleanReader : DbDataReader
{
    public override int FieldCount => 1;
    public override int Depth => 0;
    public override bool HasRows => true;
    public override bool IsClosed => false;
    public override int RecordsAffected => 0;
    private bool _read;
    public override object this[int ordinal] => GetValue(ordinal);
    public override object this[string name] => GetValue(0);
    public override bool Read() { if (_read) return false; _read = true; return true; }
    public override bool NextResult() => false;
    public override string GetName(int ordinal) => "Value";
    public override int GetOrdinal(string name) => 0;
    public override object GetValue(int ordinal) => false;
    public override bool IsDBNull(int ordinal) => false;
    public override bool GetBoolean(int ordinal) => false;
    public override Type GetFieldType(int ordinal) => typeof(bool);
    public override string GetDataTypeName(int ordinal) => "bit";
    public override byte GetByte(int ordinal) => 0;
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
    public override char GetChar(int ordinal) => '\0';
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
    public override DateTime GetDateTime(int ordinal) => DateTime.UnixEpoch;
    public override decimal GetDecimal(int ordinal) => 0m;
    public override double GetDouble(int ordinal) => 0d;
    public override float GetFloat(int ordinal) => 0f;
    public override Guid GetGuid(int ordinal) => Guid.Empty;
    public override short GetInt16(int ordinal) => 0;
    public override int GetInt32(int ordinal) => 0;
    public override long GetInt64(int ordinal) => 0;
    public override string GetString(int ordinal) => string.Empty;
    public override int GetValues(object[] values) { values[0] = false; return 1; }
    public override IEnumerator GetEnumerator() => new DbEnumerator(this, false);
}

internal sealed class BenchScalarRowReader(int scalar) : DbDataReader
{
    private bool _read;
    public override int FieldCount => 1;
    public override int Depth => 0;
    public override bool HasRows => true;
    public override bool IsClosed => false;
    public override int RecordsAffected => 1;
    public override object this[int ordinal] => scalar;
    public override object this[string name] => scalar;
    public override bool Read() { if (_read) return false; _read = true; return true; }
    public override bool NextResult() => false;
    public override string GetName(int ordinal) => "Sequence";
    public override int GetOrdinal(string name) => 0;
    public override object GetValue(int ordinal) => scalar;
    public override bool IsDBNull(int ordinal) => false;
    public override bool GetBoolean(int ordinal) => scalar != 0;
    public override byte GetByte(int ordinal) => (byte)scalar;
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
    public override char GetChar(int ordinal) => '\0';
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
    public override DateTime GetDateTime(int ordinal) => DateTime.UnixEpoch;
    public override decimal GetDecimal(int ordinal) => scalar;
    public override double GetDouble(int ordinal) => scalar;
    public override float GetFloat(int ordinal) => scalar;
    public override Guid GetGuid(int ordinal) => Guid.Empty;
    public override short GetInt16(int ordinal) => (short)scalar;
    public override int GetInt32(int ordinal) => scalar;
    public override long GetInt64(int ordinal) => scalar;
    public override string GetString(int ordinal) => string.Empty;
    public override Type GetFieldType(int ordinal) => typeof(long);
    public override string GetDataTypeName(int ordinal) => "bigint";
    public override int GetValues(object[] values) { values[0] = scalar; return 1; }
    public override IEnumerator GetEnumerator() => new DbEnumerator(this, false);
}

internal sealed class BenchClaimDataReader : DbDataReader
{
    private static readonly string[] DtoColumns =
    [
        "Id", "LeaseToken", "AttemptCount", "TransportName", "Destination", "RoutingKey",
        "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc",
    ];

    private static readonly string[] EntityColumns =
    [
        "Id", "AttemptCount", "CreatedAtUtc", "DeadLetteredAtUtc", "Destination", "LastError",
        "LeaseToken", "LeaseUntilUtc", "NextAttemptAtUtc", "OutboxMessageId", "PublishedAtUtc",
        "RoutingKey", "Sequence", "Status", "TransportName",
    ];

    private readonly int _totalRows;
    private readonly bool _entityMode;
    private int _row = -1;
    private readonly Guid[] _ids;
    private readonly Guid[] _leases;
    private readonly string[] _msgIds;
    private static readonly DateTime FixedUtc = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    public BenchClaimDataReader(int totalRows, bool isEfEntityProjection)
    {
        _totalRows = totalRows;
        _entityMode = isEfEntityProjection;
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

    public override int FieldCount => _entityMode ? EntityColumns.Length : DtoColumns.Length;
    public override int Depth => 0;
    public override bool HasRows => _totalRows > 0;
    public override bool IsClosed => false;
    public override int RecordsAffected => -1;
    public override object this[int ordinal] => GetValue(ordinal);
    public override object this[string name] => GetValue(GetOrdinal(name));

    public override bool Read()
    {
        _row++;
        return _row < _totalRows;
    }

    public override bool NextResult() => false;
    public override string GetName(int ordinal) => _entityMode ? EntityColumns[ordinal] : DtoColumns[ordinal];

    public override int GetOrdinal(string name)
    {
        var cols = _entityMode ? EntityColumns : DtoColumns;
        for (var i = 0; i < cols.Length; i++)
        {
            if (string.Equals(cols[i], name, StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }

        return -1;
    }

    public override bool IsDBNull(int ordinal) =>
        _entityMode
            ? ordinal is 3 or 5 or 7 or 10 or 11
            : ordinal == 5;

    public override object GetValue(int ordinal)
    {
        if (IsDBNull(ordinal)) return DBNull.Value;
        if (_entityMode)
        {
            return ordinal switch
            {
                0 => _ids[_row],
                1 => 1,
                2 => FixedUtc,
                4 => "publish:bench.order/v1",
                6 => _leases[_row],
                8 => FixedUtc,
                9 => _ids[_row],
                12 => (long)(_row + 1),
                13 => (byte)1,
                14 => "rabbit",
                _ => DBNull.Value,
            };
        }

        return ordinal switch
        {
            0 => _ids[_row],
            1 => _leases[_row],
            2 => 1,
            3 => "rabbit",
            4 => "publish:bench.order/v1",
            6 => _msgIds[_row],
            7 => "bench.order",
            8 => 1,
            9 => "application/json",
            10 => """{"orderId":"ord-1"}""",
            11 => """{"x-trace":"1"}""",
            12 => FixedUtc,
            _ => DBNull.Value,
        };
    }

    public override Guid GetGuid(int ordinal) => (Guid)GetValue(ordinal);
    public override int GetInt32(int ordinal) => (int)GetValue(ordinal);
    public override long GetInt64(int ordinal) => (long)GetValue(ordinal);
    public override byte GetByte(int ordinal) => (byte)GetValue(ordinal);
    public override string GetString(int ordinal) => (string)GetValue(ordinal);
    public override DateTime GetDateTime(int ordinal) => (DateTime)GetValue(ordinal);
    public override bool GetBoolean(int ordinal) => (bool)GetValue(ordinal);
    public override short GetInt16(int ordinal) => (short)GetValue(ordinal);
    public override decimal GetDecimal(int ordinal) => (decimal)GetValue(ordinal);
    public override double GetDouble(int ordinal) => (double)GetValue(ordinal);
    public override float GetFloat(int ordinal) => (float)GetValue(ordinal);
    public override char GetChar(int ordinal) => (char)GetValue(ordinal);
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
    public override Type GetFieldType(int ordinal) =>
        _entityMode
            ? ordinal switch
            {
                0 or 6 or 9 => typeof(Guid),
                1 => typeof(int),
                2 or 3 or 7 or 8 or 10 => typeof(DateTime),
                12 => typeof(long),
                13 => typeof(byte),
                _ => typeof(string),
            }
            : ordinal switch
            {
                0 or 1 => typeof(Guid),
                2 or 8 => typeof(int),
                12 => typeof(DateTime),
                _ => typeof(string),
            };
    public override string GetDataTypeName(int ordinal) => GetFieldType(ordinal).Name;
    public override int GetValues(object[] values)
    {
        var len = Math.Min(values.Length, FieldCount);
        for (var i = 0; i < len; i++) values[i] = GetValue(i);
        return len;
    }

    public override IEnumerator GetEnumerator() => new DbEnumerator(this, false);
}
