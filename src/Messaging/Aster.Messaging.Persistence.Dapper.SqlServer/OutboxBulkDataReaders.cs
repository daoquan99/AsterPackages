using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;

namespace Aster.Messaging.Persistence.Dapper.SqlServer;

internal abstract class BulkDataReaderBase : DbDataReader
{
    private readonly string[] _columnNames;
    private readonly Dictionary<string, int> _ordinals;
    protected int Index = -1;

    protected BulkDataReaderBase(string[] columnNames)
    {
        _columnNames = columnNames;
        _ordinals = new Dictionary<string, int>(columnNames.Length, StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < columnNames.Length; i++)
        {
            _ordinals[columnNames[i]] = i;
        }
    }

    public sealed override int FieldCount => _columnNames.Length;
    public sealed override int Depth => 0;
    public sealed override bool IsClosed => false;
    public sealed override int RecordsAffected => -1;
    public sealed override object this[int ordinal] => GetValue(ordinal);
    public sealed override object this[string name] => GetValue(GetOrdinal(name));

    public sealed override string GetName(int ordinal) => _columnNames[ordinal];

    public sealed override int GetOrdinal(string name)
    {
        if (_ordinals.TryGetValue(name, out var ordinal))
        {
            return ordinal;
        }

        throw new ArgumentOutOfRangeException(nameof(name), name, $"Column '{name}' does not exist.");
    }

    public sealed override bool IsDBNull(int ordinal)
    {
        var val = GetValue(ordinal);
        return val is null || val == DBNull.Value;
    }

    public sealed override string GetDataTypeName(int ordinal) => GetFieldType(ordinal).Name;
    public sealed override Type GetFieldType(int ordinal) => typeof(object);

    public sealed override bool GetBoolean(int ordinal) => (bool)GetValue(ordinal);
    public sealed override byte GetByte(int ordinal) => (byte)GetValue(ordinal);
    public sealed override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();
    public sealed override char GetChar(int ordinal) => (char)GetValue(ordinal);
    public sealed override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();
    public sealed override DateTime GetDateTime(int ordinal) => (DateTime)GetValue(ordinal);
    public sealed override decimal GetDecimal(int ordinal) => (decimal)GetValue(ordinal);
    public sealed override double GetDouble(int ordinal) => (double)GetValue(ordinal);
    public sealed override float GetFloat(int ordinal) => (float)GetValue(ordinal);
    public sealed override Guid GetGuid(int ordinal) => (Guid)GetValue(ordinal);
    public sealed override short GetInt16(int ordinal) => (short)GetValue(ordinal);
    public sealed override int GetInt32(int ordinal) => (int)GetValue(ordinal);
    public sealed override long GetInt64(int ordinal) => (long)GetValue(ordinal);
    public sealed override string GetString(int ordinal) => (string)GetValue(ordinal);

    public sealed override int GetValues(object[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        var count = Math.Min(values.Length, FieldCount);
        for (var i = 0; i < count; i++)
        {
            values[i] = GetValue(i);
        }

        return count;
    }

    public sealed override bool NextResult() => false;
    public sealed override IEnumerator GetEnumerator() => new DbEnumerator(this, closeReader: false);

    [DoesNotReturn]
    protected static object ThrowInvalidOrdinal(int ordinal) => throw new ArgumentOutOfRangeException(nameof(ordinal), ordinal, "Invalid column ordinal.");
}

internal sealed class OutboxMessagesBulkDataReader(IReadOnlyList<OutboxMessageRecord> messages)
    : BulkDataReaderBase(Columns)
{
    internal static readonly string[] Columns =
    [
        "Id",
        "MessageId",
        "MessageType",
        "SchemaVersion",
        "ContentType",
        "Payload",
        "Headers",
        "CreatedAtUtc",
        "CorrelationId",
        "CausationId",
        "TraceParent",
        "TenantId",
        "PartitionKey",
    ];

    public override bool HasRows => messages.Count > 0;

    public override bool Read()
    {
        Index++;
        return Index < messages.Count;
    }

    public override object GetValue(int ordinal)
    {
        var row = messages[Index];
        return ordinal switch
        {
            0 => row.Id,
            1 => row.MessageId,
            2 => row.MessageType,
            3 => row.SchemaVersion,
            4 => row.ContentType,
            5 => row.PayloadText,
            6 => row.HeadersJson,
            7 => row.CreatedAtUtc,
            8 => (object?)row.CorrelationId ?? DBNull.Value,
            9 => (object?)row.CausationId ?? DBNull.Value,
            10 => (object?)row.TraceParent ?? DBNull.Value,
            11 => (object?)row.TenantId ?? DBNull.Value,
            12 => (object?)row.PartitionKey ?? DBNull.Value,
            _ => ThrowInvalidOrdinal(ordinal),
        };
    }
}

internal sealed class OutboxDeliveriesBulkDataReader(
    IReadOnlyList<OutboxDeliveryRecord> deliveries,
    bool includeNextAttemptAtUtc)
    : BulkDataReaderBase(includeNextAttemptAtUtc ? ScheduledColumns : ImmediateColumns)
{
    private static readonly string[] ImmediateColumns =
    [
        "Id",
        "OutboxMessageId",
        "TransportName",
        "Destination",
        "RoutingKey",
        "Status",
        "AttemptCount",
    ];

    private static readonly string[] ScheduledColumns =
    [
        "Id",
        "OutboxMessageId",
        "TransportName",
        "Destination",
        "RoutingKey",
        "Status",
        "AttemptCount",
        "NextAttemptAtUtc",
    ];

    public override bool HasRows => deliveries.Count > 0;

    public override bool Read()
    {
        Index++;
        return Index < deliveries.Count;
    }

    public override object GetValue(int ordinal)
    {
        var row = deliveries[Index];
        return ordinal switch
        {
            0 => row.Id,
            1 => row.OutboxMessageId,
            2 => row.TransportName,
            3 => row.Destination,
            4 => (object?)row.RoutingKey ?? DBNull.Value,
            5 => row.Status,
            6 => row.AttemptCount,
            7 when includeNextAttemptAtUtc => row.ScheduledNextAttemptAtUtc
                ?? throw new InvalidOperationException("Scheduled bulk insert expected ScheduledNextAttemptAtUtc."),
            _ => ThrowInvalidOrdinal(ordinal),
        };
    }
}
