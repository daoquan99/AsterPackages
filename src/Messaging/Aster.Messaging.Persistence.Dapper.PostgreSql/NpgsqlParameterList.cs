using System.Data;
using System.Runtime.InteropServices;
using Dapper;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.Dapper.PostgreSql;

/// <summary>
/// O(n) <see cref="SqlMapper.IDynamicParameters"/> parameter list that populates
/// <see cref="NpgsqlParameterCollection"/> directly without <c>DynamicParameters</c>'
/// <c>Contains(name)</c> scans or per-parameter dictionary allocations.
/// </summary>
internal sealed class NpgsqlParameterList(int capacity = 16) : SqlMapper.IDynamicParameters
{
    private readonly List<Entry> _entries = new(capacity);

    private readonly record struct Entry(
        string Name,
        NpgsqlDbType NpgsqlDbType,
        DbType DbType,
        object Value);

    public void AddUuid(string name, Guid value) =>
        _entries.Add(new Entry(name, NpgsqlDbType.Uuid, DbType.Guid, value));

    public void AddText(string name, string? value) =>
        _entries.Add(new Entry(name, NpgsqlDbType.Text, DbType.String, (object?)value ?? DBNull.Value));

    public void AddSmallint(string name, short value) =>
        _entries.Add(new Entry(name, NpgsqlDbType.Smallint, DbType.Int16, value));

    public void AddInteger(string name, int value) =>
        _entries.Add(new Entry(name, NpgsqlDbType.Integer, DbType.Int32, value));

    public void AddTimestampTz(string name, DateTime value) =>
        _entries.Add(new Entry(name, NpgsqlDbType.TimestampTz, DbType.DateTime, value));

    public void AddInterval(string name, TimeSpan value) =>
        _entries.Add(new Entry(name, NpgsqlDbType.Interval, DbType.Object, value));

    public void AddTextArray(string name, string[] values) =>
        _entries.Add(new Entry(name, NpgsqlDbType.Array | NpgsqlDbType.Text, DbType.Object, values));

    public void AddParameters(IDbCommand command, SqlMapper.Identity identity) => AddTo(command);

    public void AddTo(IDbCommand command)
    {
        var span = CollectionsMarshal.AsSpan(_entries);
        if (command is NpgsqlCommand npgsqlCommand)
        {
            var parameters = npgsqlCommand.Parameters;
            for (var i = 0; i < span.Length; i++)
            {
                ref readonly var entry = ref span[i];
                var p = new NpgsqlParameter(entry.Name, entry.NpgsqlDbType)
                {
                    Value = entry.Value,
                };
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
            p.Value = entry.Value;
            dbParameters.Add(p);
        }
    }
}
