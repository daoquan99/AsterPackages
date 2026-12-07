using System.Data;
using System.Runtime.InteropServices;
using Dapper;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.Dapper.SqlServer;

/// <summary>
/// O(n) <see cref="SqlMapper.IDynamicParameters"/> parameter list that populates
/// <see cref="SqlParameterCollection"/> directly without <c>DynamicParameters</c>'
/// O(n²) <c>Contains(name)</c> linear scans or per-parameter dictionary allocations.
/// </summary>
internal sealed class SqlParameterList(int capacity = 16) : SqlMapper.IDynamicParameters
{
    private readonly List<Entry> _entries = new(capacity);

    private readonly record struct Entry(
        string Name,
        SqlDbType SqlDbType,
        DbType DbType,
        int Size,
        object Value);

    public void AddGuid(string name, Guid value) =>
        _entries.Add(new Entry(name, SqlDbType.UniqueIdentifier, DbType.Guid, 0, value));

    public void AddInt32(string name, int value) =>
        _entries.Add(new Entry(name, SqlDbType.Int, DbType.Int32, 0, value));

    public void AddByte(string name, byte value) =>
        _entries.Add(new Entry(name, SqlDbType.TinyInt, DbType.Byte, 0, value));

    public void AddDateTime2(string name, DateTime value) =>
        _entries.Add(new Entry(name, SqlDbType.DateTime2, DbType.DateTime2, 0, value));

    public void AddDateTime2(string name, DateTime? value) =>
        _entries.Add(new Entry(name, SqlDbType.DateTime2, DbType.DateTime2, 0, value ?? (object)DBNull.Value));

    public void AddNVarChar(string name, string? value, int size) =>
        _entries.Add(new Entry(name, SqlDbType.NVarChar, DbType.String, size, (object?)value ?? DBNull.Value));

    public void AddVarBinary(string name, byte[] value, int size) =>
        _entries.Add(new Entry(name, SqlDbType.VarBinary, DbType.Binary, size, value));

    public void AddParameters(IDbCommand command, SqlMapper.Identity identity) => AddTo(command);

    public void AddTo(IDbCommand command)
    {
        var span = CollectionsMarshal.AsSpan(_entries);
        if (command is SqlCommand sqlCommand)
        {
            var parameters = sqlCommand.Parameters;
            for (var i = 0; i < span.Length; i++)
            {
                ref readonly var entry = ref span[i];
                var p = entry.Size != 0
                    ? new SqlParameter(entry.Name, entry.SqlDbType, entry.Size)
                    : new SqlParameter(entry.Name, entry.SqlDbType);
                p.Value = entry.Value;
                parameters.Add(p);
            }

            return;
        }

        var dbParameters = command.Parameters;
        for (var i = 0; i < span.Length; i++)
        {
            ref readonly var entry = ref span[i];
            var p = command.CreateParameter();
            p.ParameterName = entry.Name;
            p.DbType = entry.DbType;
            if (entry.Size != 0)
            {
                p.Size = entry.Size;
            }

            p.Value = entry.Value;
            dbParameters.Add(p);
        }
    }
}
