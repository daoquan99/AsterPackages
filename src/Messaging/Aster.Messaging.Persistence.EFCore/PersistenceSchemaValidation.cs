using System.Security.Cryptography;
using System.Text.RegularExpressions;
using Aster.Messaging.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal static partial class PersistenceSchemaValidation
{
    public const string DefaultSchema = "messaging";
    public const string InboxPrimaryKeyName = "PK_InboxMessages";
    public const int MaxConsumerNameLength = 200;
    public const int MaxErrorLength = 4000;

    [GeneratedRegex(@"\A[A-Za-z_][A-Za-z0-9_]{0,127}\z", RegexOptions.CultureInvariant)]
    private static partial Regex SchemaNameRegex();

    public static string ValidateSchema(string schema, string paramName)
    {
        ArgumentNullException.ThrowIfNull(schema, paramName);
        if (!SchemaNameRegex().IsMatch(schema))
        {
            throw new ArgumentException(
                "Schema name must match '\\A[A-Za-z_][A-Za-z0-9_]{0,127}\\z'.",
                paramName);
        }

        return schema;
    }

    public static Guid NewSequentialGuid() =>
        NewSequentialGuid(DateTimeOffset.UtcNow);

    internal static Guid NewSequentialGuid(DateTimeOffset utcNow)
    {
#if NET9_0_OR_GREATER
        return Guid.CreateVersion7(utcNow);
#else
        _ = utcNow;
        return Guid.NewGuid();
#endif
    }

    /// <summary>
    /// Generates a valid RFC 9562 UUIDv7 whose big-endian and <see cref="Guid.CompareTo(Guid)"/>
    /// ordering strictly increases with <paramref name="ordinal"/> for a given <paramref name="unixMs"/>.
    /// </summary>
    public static Guid NewBatchSequentialGuid(long unixMs, int ordinal)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(ordinal);

        Span<byte> bytes = stackalloc byte[16];
        RandomNumberGenerator.Fill(bytes[9..]);

        var effectiveMs = unixMs + ((long)ordinal >> 18);
        var subOrdinal = ordinal & 0x3FFFF;

        bytes[0] = (byte)(effectiveMs >> 40);
        bytes[1] = (byte)(effectiveMs >> 32);
        bytes[2] = (byte)(effectiveMs >> 24);
        bytes[3] = (byte)(effectiveMs >> 16);
        bytes[4] = (byte)(effectiveMs >> 8);
        bytes[5] = (byte)effectiveMs;
        bytes[6] = (byte)(0x70 | ((subOrdinal >> 14) & 0x0F));
        bytes[7] = (byte)((subOrdinal >> 6) & 0xFF);
        bytes[8] = (byte)(0x80 | (subOrdinal & 0x3F));

        return new Guid(bytes, bigEndian: true);
    }

    internal static void TryAddSqlServerOutboxIdGenerator(IServiceCollection services) =>
        services.TryAddSingleton<IOutboxIdGenerator>(SqlServerOutboxIdGenerator.Shared);
}

internal sealed class UuidV7EfOutboxIdGenerator : IOutboxIdGenerator
{
    public static UuidV7EfOutboxIdGenerator Instance { get; } = new();

    public Guid NewId(DateTimeOffset utcNow) =>
        PersistenceSchemaValidation.NewSequentialGuid(utcNow);

    public Guid NewBatchId(DateTimeOffset batchTimestamp, int ordinal) =>
        PersistenceSchemaValidation.NewBatchSequentialGuid(batchTimestamp.ToUnixTimeMilliseconds(), ordinal);
}
