using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;

namespace Aster.Messaging.Persistence.Dapper.Tests.Fakes;

internal sealed record RecordedCommand(
    string CommandText,
    CommandType CommandType,
    IReadOnlyDictionary<string, object?> Parameters,
    bool HasTransaction);

internal sealed class FakeDbConnection : DbConnection
{
    private ConnectionState _state = ConnectionState.Closed;
    private string _connectionString = string.Empty;

    public List<RecordedCommand> Commands { get; } = [];
    public List<FakeDbTransaction> Transactions { get; } = [];
    public Queue<Func<RecordedCommand, object?>> ScalarHandlers { get; } = new();
    public Queue<Func<RecordedCommand, int>> NonQueryHandlers { get; } = new();
    public Queue<Func<RecordedCommand, DbDataReader>> ReaderHandlers { get; } = new();
    public List<CommandBehavior> ReaderBehaviors { get; } = [];
    public int OpenCount { get; private set; }
    public int CloseCount { get; private set; }

    public void SetState(ConnectionState state) => _state = state;

    [AllowNull]
    public override string ConnectionString
    {
        get => _connectionString;
        set => _connectionString = value ?? string.Empty;
    }

    public override string Database => "FakeDb";
    public override string DataSource => "FakeSource";
    public override string ServerVersion => "1.0";
    public override ConnectionState State => _state;

    public override void ChangeDatabase(string databaseName) { }

    public override void Close()
    {
        _state = ConnectionState.Closed;
        CloseCount++;
    }

    public override void Open()
    {
        _state = ConnectionState.Open;
        OpenCount++;
    }

    public override Task OpenAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Open();
        return Task.CompletedTask;
    }

    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
    {
        var tx = new FakeDbTransaction(this, isolationLevel);
        Transactions.Add(tx);
        return tx;
    }

    protected override DbCommand CreateDbCommand() => new FakeDbCommand(this);
}

internal sealed class FakeDbTransaction(FakeDbConnection connection, IsolationLevel isolationLevel) : DbTransaction
{
    public bool IsCommitted { get; private set; }
    public bool IsRolledBack { get; private set; }
    public bool IsDisposed { get; private set; }

    public override IsolationLevel IsolationLevel => isolationLevel;
    protected override DbConnection DbConnection => connection;

    public override void Commit() => IsCommitted = true;

    public override Task CommitAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Commit();
        return Task.CompletedTask;
    }

    public override void Rollback() => IsRolledBack = true;

    public override Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Rollback();
        return Task.CompletedTask;
    }

    protected override void Dispose(bool disposing)
    {
        IsDisposed = true;
        base.Dispose(disposing);
    }
}

internal sealed class FakeDbCommand(FakeDbConnection connection) : DbCommand
{
    private readonly FakeDbParameterCollection _parameters = new();
    private string _commandText = string.Empty;
    private DbConnection? _connection = connection;
    private DbTransaction? _transaction;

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
    protected override DbConnection? DbConnection { get => _connection; set => _connection = value; }
    protected override DbParameterCollection DbParameterCollection => _parameters;
    protected override DbTransaction? DbTransaction { get => _transaction; set => _transaction = value; }

    public override void Cancel() { }
    public override void Prepare() { }

    protected override DbParameter CreateDbParameter() => new FakeDbParameter();

    private RecordedCommand Capture()
    {
        var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (DbParameter p in _parameters)
        {
            dict[p.ParameterName] = p.Value;
        }

        var recorded = new RecordedCommand(_commandText, CommandType, dict, _transaction is not null);
        connection.Commands.Add(recorded);
        return recorded;
    }

    public override int ExecuteNonQuery()
    {
        var cmd = Capture();
        return connection.NonQueryHandlers.TryDequeue(out var handler) ? handler(cmd) : 1;
    }

    public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(ExecuteNonQuery());
    }

    public override object? ExecuteScalar()
    {
        var cmd = Capture();
        return connection.ScalarHandlers.TryDequeue(out var handler) ? handler(cmd) : 1;
    }

    public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(ExecuteScalar());
    }

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        var cmd = Capture();
        connection.ReaderBehaviors.Add(behavior);
        return connection.ReaderHandlers.TryDequeue(out var handler)
            ? handler(cmd)
            : new EmptyDbDataReader();
    }

    protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(ExecuteDbDataReader(behavior));
    }
}

internal sealed class FakeDbParameter : DbParameter
{
    private string _name = string.Empty;
    private string _sourceColumn = string.Empty;
    private object? _value;

    public bool RejectArraysAndTimeSpan { get; set; }

    public override DbType DbType { get; set; } = DbType.String;
    public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
    public override bool IsNullable { get; set; }

    [AllowNull]
    public override string ParameterName { get => _name; set => _name = value ?? string.Empty; }

    [AllowNull]
    public override string SourceColumn { get => _sourceColumn; set => _sourceColumn = value ?? string.Empty; }

    public override object? Value
    {
        get => _value;
        set
        {
            if (RejectArraysAndTimeSpan && value is Array and not byte[] || (RejectArraysAndTimeSpan && value is TimeSpan))
            {
                throw new NotSupportedException($"Wrapped non-provider parameter cannot bind {value.GetType().Name}.");
            }

            _value = value;
        }
    }

    public override bool SourceColumnNullMapping { get; set; }
    public override int Size { get; set; }

    public override void ResetDbType() { }
}

internal sealed class StrictPassThroughDbConnection(FakeDbConnection inner) : DbConnection
{
    [AllowNull]
    public override string ConnectionString { get => inner.ConnectionString; set => inner.ConnectionString = value ?? string.Empty; }
    public override string Database => inner.Database;
    public override string DataSource => inner.DataSource;
    public override string ServerVersion => inner.ServerVersion;
    public override ConnectionState State => inner.State;
    public override void ChangeDatabase(string databaseName) => inner.ChangeDatabase(databaseName);
    public override void Close() => inner.Close();
    public override void Open() => inner.Open();
    public override Task OpenAsync(CancellationToken cancellationToken) => inner.OpenAsync(cancellationToken);

    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) =>
        new StrictPassThroughDbTransaction(this, inner.BeginTransaction(isolationLevel));

    protected override DbCommand CreateDbCommand() =>
        new StrictPassThroughDbCommand(this, inner.CreateCommand());

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            inner.Dispose();
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        await inner.DisposeAsync().ConfigureAwait(false);
        await base.DisposeAsync().ConfigureAwait(false);
    }
}

internal sealed class StrictPassThroughDbTransaction(StrictPassThroughDbConnection conn, DbTransaction inner) : DbTransaction
{
    internal DbTransaction Inner => inner;
    public override IsolationLevel IsolationLevel => inner.IsolationLevel;
    protected override DbConnection DbConnection => conn;
    public override void Commit() => inner.Commit();
    public override Task CommitAsync(CancellationToken cancellationToken = default) => inner.CommitAsync(cancellationToken);
    public override void Rollback() => inner.Rollback();
    public override Task RollbackAsync(CancellationToken cancellationToken = default) => inner.RollbackAsync(cancellationToken);

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            inner.Dispose();
        }

        base.Dispose(disposing);
    }

    public override async ValueTask DisposeAsync()
    {
        await inner.DisposeAsync().ConfigureAwait(false);
        await base.DisposeAsync().ConfigureAwait(false);
    }
}

internal sealed class StrictPassThroughDbCommand(StrictPassThroughDbConnection conn, DbCommand inner) : DbCommand
{
    private DbConnection? _conn = conn;
    private DbTransaction? _tx;
    private readonly StrictPassThroughParameterCollection _parameters = new(inner.Parameters);

    [AllowNull]
    public override string CommandText { get => inner.CommandText; set => inner.CommandText = value ?? string.Empty; }
    public override int CommandTimeout { get => inner.CommandTimeout; set => inner.CommandTimeout = value; }
    public override CommandType CommandType { get => inner.CommandType; set => inner.CommandType = value; }
    public override bool DesignTimeVisible { get => inner.DesignTimeVisible; set => inner.DesignTimeVisible = value; }
    public override UpdateRowSource UpdatedRowSource { get => inner.UpdatedRowSource; set => inner.UpdatedRowSource = value; }
    protected override DbConnection? DbConnection { get => _conn; set => _conn = value; }
    protected override DbParameterCollection DbParameterCollection => _parameters;

    protected override DbTransaction? DbTransaction
    {
        get => _tx;
        set
        {
            _tx = value;
            inner.Transaction = value is StrictPassThroughDbTransaction wrapped ? wrapped.Inner : value;
        }
    }

    public override void Cancel() => inner.Cancel();
    public override void Prepare() => inner.Prepare();
    public override int ExecuteNonQuery() => inner.ExecuteNonQuery();
    public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken) => inner.ExecuteNonQueryAsync(cancellationToken);
    public override object? ExecuteScalar() => inner.ExecuteScalar();
    public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken) => inner.ExecuteScalarAsync(cancellationToken);

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => inner.ExecuteReader(behavior);
    protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) => inner.ExecuteReaderAsync(behavior, cancellationToken);

    protected override DbParameter CreateDbParameter()
    {
        var p = (FakeDbParameter)inner.CreateParameter();
        p.RejectArraysAndTimeSpan = true;
        return new StrictPassThroughDbParameter(p);
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            inner.Dispose();
        }

        base.Dispose(disposing);
    }
}

internal sealed class StrictPassThroughDbParameter(FakeDbParameter inner) : DbParameter
{
    internal FakeDbParameter Inner => inner;
    public override DbType DbType { get => inner.DbType; set => inner.DbType = value; }
    public override ParameterDirection Direction { get => inner.Direction; set => inner.Direction = value; }
    public override bool IsNullable { get => inner.IsNullable; set => inner.IsNullable = value; }
    [AllowNull]
    public override string ParameterName { get => inner.ParameterName; set => inner.ParameterName = value ?? string.Empty; }
    [AllowNull]
    public override string SourceColumn { get => inner.SourceColumn; set => inner.SourceColumn = value ?? string.Empty; }
    public override object? Value { get => inner.Value; set => inner.Value = value; }
    public override bool SourceColumnNullMapping { get => inner.SourceColumnNullMapping; set => inner.SourceColumnNullMapping = value; }
    public override int Size { get => inner.Size; set => inner.Size = value; }
    public override void ResetDbType() => inner.ResetDbType();
}

internal sealed class StrictPassThroughParameterCollection(DbParameterCollection inner) : DbParameterCollection
{
    private readonly List<DbParameter> _wrappers = [];
    public override int Count => _wrappers.Count;
    public override object SyncRoot => ((ICollection)_wrappers).SyncRoot;
    private static DbParameter Unwrap(object value) => value is StrictPassThroughDbParameter w ? w.Inner : (DbParameter)value;
    public override int Add(object value) { _wrappers.Add((DbParameter)value); return inner.Add(Unwrap(value)); }
    public override void AddRange(Array values) { foreach (var v in values) _ = Add(v); }
    public override void Clear() { _wrappers.Clear(); inner.Clear(); }
    public override bool Contains(object value) => _wrappers.Contains((DbParameter)value);
    public override bool Contains(string value) => inner.Contains(value);
    public override void CopyTo(Array array, int index) => ((ICollection)_wrappers).CopyTo(array, index);
    public override IEnumerator GetEnumerator() => _wrappers.GetEnumerator();
    public override int IndexOf(object value) => _wrappers.IndexOf((DbParameter)value);
    public override int IndexOf(string parameterName) => inner.IndexOf(parameterName);
    public override void Insert(int index, object value) { _wrappers.Insert(index, (DbParameter)value); inner.Insert(index, Unwrap(value)); }
    public override void Remove(object value) { _wrappers.Remove((DbParameter)value); inner.Remove(Unwrap(value)); }
    public override void RemoveAt(int index) { _wrappers.RemoveAt(index); inner.RemoveAt(index); }
    public override void RemoveAt(string parameterName) { var idx = IndexOf(parameterName); if (idx >= 0) RemoveAt(idx); }
    protected override DbParameter GetParameter(int index) => _wrappers[index];
    protected override DbParameter GetParameter(string parameterName) => _wrappers[IndexOf(parameterName)];
    protected override void SetParameter(int index, DbParameter value) { _wrappers[index] = value; inner[index] = Unwrap(value); }
    protected override void SetParameter(string parameterName, DbParameter value) { var idx = IndexOf(parameterName); SetParameter(idx, value); }
}

internal sealed class FakeDbParameterCollection : DbParameterCollection
{
    private readonly List<DbParameter> _items = [];
    public override int Count => _items.Count;
    public override object SyncRoot => _items;
    public override int Add(object value) { _items.Add((DbParameter)value); return _items.Count - 1; }
    public override void AddRange(Array values) { foreach (var v in values) _items.Add((DbParameter)v); }
    public override void Clear() => _items.Clear();
    public override bool Contains(object value) => _items.Contains((DbParameter)value);
    public override bool Contains(string value) => IndexOf(value) >= 0;
    public override void CopyTo(Array array, int index) => ((ICollection)_items).CopyTo(array, index);
    public override IEnumerator GetEnumerator() => _items.GetEnumerator();
    public override int IndexOf(object value) => _items.IndexOf((DbParameter)value);
    public override int IndexOf(string parameterName) => _items.FindIndex(p => string.Equals(p.ParameterName, parameterName, StringComparison.Ordinal));
    public override void Insert(int index, object value) => _items.Insert(index, (DbParameter)value);
    public override void Remove(object value) => _items.Remove((DbParameter)value);
    public override void RemoveAt(int index) => _items.RemoveAt(index);
    public override void RemoveAt(string parameterName)
    {
        var idx = IndexOf(parameterName);
        if (idx >= 0) _items.RemoveAt(idx);
    }

    protected override DbParameter GetParameter(int index) => _items[index];
    protected override DbParameter GetParameter(string parameterName) => _items[IndexOf(parameterName)];
    protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
    protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOf(parameterName)] = value;
}

internal sealed class EmptyDbDataReader : DbDataReader
{
    public override object this[int ordinal] => throw new IndexOutOfRangeException();
    public override object this[string name] => throw new IndexOutOfRangeException();
    public override int Depth => 0;
    public override int FieldCount => 0;
    public override bool HasRows => false;
    public override bool IsClosed => false;
    public override int RecordsAffected => 0;
    public override bool GetBoolean(int ordinal) => false;
    public override byte GetByte(int ordinal) => 0;
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
    public override char GetChar(int ordinal) => '\0';
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
    public override string GetDataTypeName(int ordinal) => string.Empty;
    public override DateTime GetDateTime(int ordinal) => default;
    public override decimal GetDecimal(int ordinal) => 0;
    public override double GetDouble(int ordinal) => 0;
    public override IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
    public override Type GetFieldType(int ordinal) => typeof(object);
    public override float GetFloat(int ordinal) => 0;
    public override Guid GetGuid(int ordinal) => Guid.Empty;
    public override short GetInt16(int ordinal) => 0;
    public override int GetInt32(int ordinal) => 0;
    public override long GetInt64(int ordinal) => 0;
    public override string GetName(int ordinal) => string.Empty;
    public override int GetOrdinal(string name) => -1;
    public override string GetString(int ordinal) => string.Empty;
    public override object GetValue(int ordinal) => DBNull.Value;
    public override int GetValues(object[] values) => 0;
    public override bool IsDBNull(int ordinal) => true;
    public override bool NextResult() => false;
    public override bool Read() => false;
}
