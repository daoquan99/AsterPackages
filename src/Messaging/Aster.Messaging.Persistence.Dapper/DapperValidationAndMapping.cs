using System.Buffers;
using System.Collections.Frozen;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Aster.Messaging.Persistence;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.Dapper;

internal static class DapperSchemaValidation
{
    public const int SqlServerMaxIdentifierChars = 128;
    public const int PostgreSqlMaxIdentifierUtf8Bytes = 63;
    public const int MaxConsumerNameLength = 200;
    public const int MaxTransportNameLength = 128;
    public const int MaxMessageIdLength = 128;
    public const int MaxMessageTypeLength = 256;
    public const int MaxContentTypeLength = 128;
    public const int MaxDestinationLength = 512;
    public const int MaxRoutingKeyLength = 256;
    public const int MaxCorrelationIdLength = 128;
    public const int MaxCausationIdLength = 128;
    public const int MaxTraceParentLength = 256;
    public const int MaxTenantIdLength = 128;
    public const int MaxPartitionKeyLength = 256;
    public const int MaxSagaNameLength = 200;
    public const int MaxSagaStateLength = 128;

    public static void ValidateRequiredMaxLength(string? value, int maxLength, string paramName)
    {
        if (string.IsNullOrEmpty(value) || value.Length > maxLength)
        {
            throw new ArgumentException($"{paramName} must be 1 to {maxLength} characters.", paramName);
        }
    }

    public static void ValidateOptionalMaxLength(string? value, int maxLength, string paramName)
    {
        if (value is not null && value.Length > maxLength)
        {
            throw new ArgumentException($"{paramName} cannot exceed {maxLength} characters.", paramName);
        }
    }

    private static readonly SearchValues<char> ControlChars = SearchValues.Create(
        "\u0000\u0001\u0002\u0003\u0004\u0005\u0006\u0007\u0008\u0009\u000A\u000B\u000C\u000D\u000E\u000F" +
        "\u0010\u0011\u0012\u0013\u0014\u0015\u0016\u0017\u0018\u0019\u001A\u001B\u001C\u001D\u001E\u001F\u007F");

    public static void ValidateCommonSchema(string? schema, string dialectName, List<string> errors)
    {
        if (string.IsNullOrWhiteSpace(schema))
        {
            errors.Add($"Dapper {dialectName} schema name cannot be null, empty, or whitespace.");
            return;
        }

        if (!string.Equals(schema, schema.Trim(), StringComparison.Ordinal))
        {
            errors.Add($"Dapper {dialectName} schema name cannot start or end with whitespace.");
        }

        if (schema.AsSpan().IndexOfAny(ControlChars) >= 0)
        {
            errors.Add($"Dapper {dialectName} schema name contains control characters.");
        }
    }

    public static void ValidateMessagingOptions(
        AsterDapperMessagingOptions options,
        string providerName,
        Action<string?, List<string>> validateSchemaName,
        List<string> errors)
    {
        validateSchemaName(options.Schema, errors);

        if (string.IsNullOrWhiteSpace(options.ConnectionString) && options.ConnectionFactory is null)
        {
            errors.Add($"Dapper {providerName} requires either ConnectionString or ConnectionFactory.");
        }

        if (options.BulkInsertThreshold < 1)
        {
            errors.Add($"BulkInsertThreshold must be at least 1 (actual: {options.BulkInsertThreshold}).");
        }

        if (options.CommandTimeout <= TimeSpan.Zero)
        {
            errors.Add($"CommandTimeout must be greater than zero (actual: {options.CommandTimeout}).");
        }

        if (options.DefaultTransport is not null && string.IsNullOrWhiteSpace(options.DefaultTransport))
        {
            errors.Add("DefaultTransport cannot be empty or whitespace when specified.");
        }
    }

    public static void ValidateInboxOptions(AsterDapperInboxOptions options, List<string> errors)
    {
        if (options.Consumers.Count == 0)
        {
            errors.Add("AddAsterDapperInbox requires at least one consumer registered in Consumers.");
        }
    }

    public static void ValidateSagaStoreOptions(AsterDapperSagaStoreOptions options, List<string> errors)
    {
        if (options.Sagas.Count == 0)
        {
            errors.Add("AddAsterDapperSagaStore requires at least one saga handler CLR type (TSaga) registered in Sagas.");
        }
    }

    public static void ValidateCleanupOptions(AsterDapperCleanupOptions options, List<string> errors)
    {
        if (options.Interval <= TimeSpan.Zero)
        {
            errors.Add($"AsterDapperCleanupOptions.Interval must be greater than zero (actual: {options.Interval}).");
        }

        if (options.PublishedOutboxRetention <= TimeSpan.Zero)
        {
            errors.Add($"AsterDapperCleanupOptions.PublishedOutboxRetention must be greater than zero (actual: {options.PublishedOutboxRetention}).");
        }

        if (options.ProcessedInboxRetention <= TimeSpan.Zero)
        {
            errors.Add($"AsterDapperCleanupOptions.ProcessedInboxRetention must be greater than zero (actual: {options.ProcessedInboxRetention}).");
        }

        if (options.CompletedSagaRetention.HasValue && options.CompletedSagaRetention.Value <= TimeSpan.Zero)
        {
            errors.Add($"AsterDapperCleanupOptions.CompletedSagaRetention must be greater than zero when specified (actual: {options.CompletedSagaRetention}).");
        }

        if (options.ReplayHorizon < TimeSpan.Zero)
        {
            errors.Add($"AsterDapperCleanupOptions.ReplayHorizon cannot be negative (actual: {options.ReplayHorizon}).");
        }

        if (options.PublishedOutboxRetention < options.ReplayHorizon)
        {
            errors.Add($"AsterDapperCleanupOptions.PublishedOutboxRetention ({options.PublishedOutboxRetention}) must be greater than or equal to ReplayHorizon ({options.ReplayHorizon}).");
        }

        if (options.BatchSize is <= 0 or > 50_000)
        {
            errors.Add($"AsterDapperCleanupOptions.BatchSize must be between 1 and 50,000 (actual: {options.BatchSize}).");
        }

        if (options.MaxBatchesPerRun is <= 0 or > 1_000)
        {
            errors.Add($"AsterDapperCleanupOptions.MaxBatchesPerRun must be between 1 and 1,000 (actual: {options.MaxBatchesPerRun}).");
        }
    }

    public static void ThrowIfErrors(List<string> errors)
    {
        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }

    public static bool IsJsonContentType(string contentType)
    {
        if (string.IsNullOrWhiteSpace(contentType))
        {
            return false;
        }

        var semi = contentType.IndexOf(';', StringComparison.Ordinal);
        var mediaType = (semi >= 0 ? contentType[..semi] : contentType).Trim();
        return mediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase)
            || (mediaType.StartsWith("application/", StringComparison.OrdinalIgnoreCase)
                && mediaType.EndsWith("+json", StringComparison.OrdinalIgnoreCase));
    }

    public static void ValidateOutboxMessage(OutboxMessageRecord m)
    {
        ValidateRequiredMaxLength(m.MessageId, MaxMessageIdLength, nameof(m.MessageId));
        ValidateRequiredMaxLength(m.MessageType, MaxMessageTypeLength, nameof(m.MessageType));
        ValidateRequiredMaxLength(m.ContentType, MaxContentTypeLength, nameof(m.ContentType));
        ValidateOptionalMaxLength(m.CorrelationId, MaxCorrelationIdLength, nameof(m.CorrelationId));
        ValidateOptionalMaxLength(m.CausationId, MaxCausationIdLength, nameof(m.CausationId));
        ValidateOptionalMaxLength(m.TraceParent, MaxTraceParentLength, nameof(m.TraceParent));
        ValidateOptionalMaxLength(m.TenantId, MaxTenantIdLength, nameof(m.TenantId));
        ValidateOptionalMaxLength(m.PartitionKey, MaxPartitionKeyLength, nameof(m.PartitionKey));
    }

    public static void ValidateOutboxDelivery(OutboxDeliveryRecord d)
    {
        ValidateRequiredMaxLength(d.TransportName, MaxTransportNameLength, nameof(d.TransportName));
        ValidateRequiredMaxLength(d.Destination, MaxDestinationLength, nameof(d.Destination));
        ValidateOptionalMaxLength(d.RoutingKey, MaxRoutingKeyLength, nameof(d.RoutingKey));
    }
}

internal sealed class UuidV7DapperOutboxIdGenerator : IOutboxIdGenerator
{
    public static UuidV7DapperOutboxIdGenerator Instance { get; } = new();

    public Guid NewId(DateTimeOffset utcNow) =>
        DapperGuidGenerator.NewSequentialId(utcNow);

    public Guid NewBatchId(DateTimeOffset batchTimestamp, int ordinal) =>
        DapperGuidGenerator.NewBatchSequentialGuid(batchTimestamp.ToUnixTimeMilliseconds(), ordinal);
}

internal static class DapperGuidGenerator
{
    public static Guid NewSequentialId(TimeProvider timeProvider) =>
        NewSequentialId(timeProvider.GetUtcNow());

    internal static Guid NewSequentialId(DateTimeOffset utcNow)
    {
#if NET9_0_OR_GREATER
        return Guid.CreateVersion7(utcNow);
#else
        _ = utcNow;
        return Guid.NewGuid();
#endif
    }

    /// <summary>
    /// Generates a valid RFC 9562 UUIDv7 that monotonically increases with <paramref name="ordinal"/> under both
    /// standard big-endian <see cref="Guid.CompareTo(Guid)"/> / PostgreSQL <c>uuid</c> ordering and SQL Server
    /// <see cref="System.Data.SqlTypes.SqlGuid"/> clustered-key ordering (for ordinals <c>0..8191</c>) while
    /// preserving 48 cryptographic random bits per generated ID.
    /// </summary>
    public static Guid NewBatchSequentialGuid(long unixMs, int ordinal)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(ordinal);

        Span<byte> rand = stackalloc byte[7];
        RandomNumberGenerator.Fill(rand);

        Span<byte> bytes = stackalloc byte[16];
        var effectiveMs = unixMs + ((long)ordinal >> 13);
        var subOrdinal = ordinal & 0x1FFF;

        bytes[0] = (byte)(effectiveMs >> 40);
        bytes[1] = (byte)(effectiveMs >> 32);
        bytes[2] = (byte)(effectiveMs >> 24);
        bytes[3] = (byte)(effectiveMs >> 16);
        bytes[4] = (byte)(effectiveMs >> 8);
        bytes[5] = (byte)effectiveMs;
        bytes[6] = (byte)(0x70 | ((subOrdinal >> 9) & 0x0F));
        bytes[7] = (byte)((subOrdinal >> 1) & 0xFF);
        bytes[8] = (byte)(0x80 | ((subOrdinal & 0x01) << 5) | (rand[0] & 0x1F));
        bytes[9] = rand[1];
        bytes[10] = (byte)((subOrdinal >> 5) & 0xFF);
        bytes[11] = (byte)(((subOrdinal & 0x1F) << 3) | (rand[2] & 0x07));
        bytes[12] = rand[3];
        bytes[13] = rand[4];
        bytes[14] = rand[5];
        bytes[15] = rand[6];

        return new Guid(bytes, bigEndian: true);
    }

    internal const int SavepointNameLength = 30;

    private static readonly string s_uniquePrefix = BuildSavepointPrefix(hexLength: 12);
    private static long s_uniqueSavepointCounter;

    private static string BuildSavepointPrefix(int hexLength) =>
        string.Create(6 + hexLength, hexLength, static (span, len) =>
        {
            "aster_".CopyTo(span);
            Span<char> hex = stackalloc char[32];
            Guid.NewGuid().TryFormat(hex, out _, "N");
            hex[..len].CopyTo(span[6..]);
        });

    /// <summary>Returns the next non-wrapping 48-bit monotonic savepoint counter value.</summary>
    internal static long NextUniqueSavepointSequence() =>
        Interlocked.Increment(ref s_uniqueSavepointCounter) & 0xFFFF_FFFF_FFFFL;

    /// <summary>Formats a 30-character savepoint identifier directly into <paramref name="destination"/>.</summary>
    internal static void WriteSavepointName(Span<char> destination, long seq)
    {
        s_uniquePrefix.CopyTo(destination);
        seq.TryFormat(destination[18..], out _, "x12", CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Creates a non-wrapping per-call SQL savepoint identifier (<c>aster_</c> + 12-char process hex prefix + 12-char
    /// 48-bit monotonic hex counter; 30 chars total, safe for SQL Server and PostgreSQL transactions).
    /// </summary>
    public static string CreateSavepointName()
    {
        var seq = NextUniqueSavepointSequence();
        return string.Create(SavepointNameLength, seq, static (span, counter) =>
            WriteSavepointName(span, counter));
    }
}

internal static class DapperEnvelopeMapper
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    internal static readonly IReadOnlyDictionary<string, string> EmptyHeaders = FrozenDictionary<string, string>.Empty;
    internal static readonly MessageEnvelope InvalidEnvelopeSentinel = new(
        MessageId: string.Empty,
        MessageType: string.Empty,
        SchemaVersion: 0,
        ContentType: string.Empty,
        CreatedAtUtc: DateTimeOffset.UnixEpoch,
        CorrelationId: null,
        CausationId: null,
        TraceParent: null,
        TenantId: null,
        PartitionKey: null,
        Headers: EmptyHeaders,
        Body: ReadOnlyMemory<byte>.Empty);

    public static string SerializeHeaders(IReadOnlyDictionary<string, string> headers)
    {
        if (headers.Count == 0)
        {
            return "{}";
        }

        return JsonSerializer.Serialize(headers, JsonOptions);
    }

    public static IReadOnlyDictionary<string, string> DeserializeHeaders(string headersJson)
    {
        if (string.IsNullOrEmpty(headersJson) || string.Equals(headersJson, "{}", StringComparison.Ordinal))
        {
            return FrozenDictionary<string, string>.Empty;
        }

        var parsed = JsonSerializer.Deserialize<Dictionary<string, string>>(headersJson, JsonOptions);
        if (parsed is null || parsed.Count == 0)
        {
            return FrozenDictionary<string, string>.Empty;
        }

        return parsed.ToFrozenDictionary(StringComparer.Ordinal);
    }

    public static string EncodePayload(ReadOnlyMemory<byte> body) =>
        Encoding.UTF8.GetString(body.Span);

    public static ReadOnlyMemory<byte> DecodePayload(string payload) =>
        Encoding.UTF8.GetBytes(payload);

    public static DateTime EnsureUtc(DateTime value) =>
        value.Kind switch
        {
            DateTimeKind.Utc => value,
            DateTimeKind.Unspecified => DateTime.SpecifyKind(value, DateTimeKind.Utc),
            _ => value.ToUniversalTime(),
        };

    public static DateTimeOffset EnsureUtcOffset(DateTime value) =>
        new(EnsureUtc(value), TimeSpan.Zero);

    public static string TruncateError(string error, int maxLength = 4000)
    {
        if (string.IsNullOrEmpty(error))
        {
            return "Unknown error.";
        }

        return error.Length <= maxLength ? error : error[..maxLength];
    }

    /// <summary>
    /// Reads a claimed delivery row from an 18-column projection without intermediate POCO materialization.
    /// </summary>
    public static ClaimedOutboxDelivery ReadClaimedOutboxDelivery(DbDataReader reader)
    {
        // Strictly ascending ordinal access (0 -> 17), safe under CommandBehavior.SequentialAccess.
        var deliveryId = reader.GetGuid(0);
        var leaseToken = reader.GetGuid(1);
        var attemptCount = reader.GetInt32(2);
        var transportName = reader.GetString(3);
        var destination = reader.GetString(4);
        var routingKey = reader.IsDBNull(5) ? null : reader.GetString(5);
        var envelope = BuildEnvelopeFromReader(reader);
        return new ClaimedOutboxDelivery(
            deliveryId,
            leaseToken,
            attemptCount,
            transportName,
            destination,
            routingKey,
            envelope);
    }

    private static MessageEnvelope BuildEnvelopeFromReader(DbDataReader reader)
    {
        // Strictly ascending ordinal access (6 -> 17); IsDBNull(i) precedes Get*(i) before advancing to i + 1.
        if (reader.IsDBNull(6))
        {
            return InvalidEnvelopeSentinel;
        }

        var messageId = reader.GetString(6);
        if (reader.IsDBNull(7))
        {
            return InvalidEnvelopeSentinel;
        }

        var messageType = reader.GetString(7);
        if (reader.IsDBNull(8))
        {
            return InvalidEnvelopeSentinel;
        }

        var schemaVersion = reader.GetInt32(8);
        if (reader.IsDBNull(9))
        {
            return InvalidEnvelopeSentinel;
        }

        var contentType = reader.GetString(9);
        if (reader.IsDBNull(10))
        {
            return InvalidEnvelopeSentinel;
        }

        var payload = reader.GetString(10);
        if (reader.IsDBNull(11))
        {
            return InvalidEnvelopeSentinel;
        }

        var headersJson = reader.GetString(11);
        if (reader.IsDBNull(12))
        {
            return InvalidEnvelopeSentinel;
        }

        var createdAt = reader.GetDateTime(12);
        var correlationId = reader.IsDBNull(13) ? null : reader.GetString(13);
        var causationId = reader.IsDBNull(14) ? null : reader.GetString(14);
        var traceParent = reader.IsDBNull(15) ? null : reader.GetString(15);
        var tenantId = reader.IsDBNull(16) ? null : reader.GetString(16);
        var partitionKey = reader.IsDBNull(17) ? null : reader.GetString(17);

        if (!TryParseHeaders(headersJson, out var headers))
        {
            return InvalidEnvelopeSentinel;
        }

        return new MessageEnvelope(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: contentType,
            CreatedAtUtc: EnsureUtcOffset(createdAt),
            CorrelationId: correlationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: headers,
            Body: DecodePayload(payload));
    }

    public static bool TryParseHeaders(string headersJson, out IReadOnlyDictionary<string, string> headers)
    {
        if (string.IsNullOrWhiteSpace(headersJson) || string.Equals(headersJson, "{}", StringComparison.Ordinal))
        {
            headers = EmptyHeaders;
            return true;
        }

        try
        {
            using var doc = JsonDocument.Parse(headersJson);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                headers = EmptyHeaders;
                return false;
            }

            var dict = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var prop in doc.RootElement.EnumerateObject())
            {
                if (prop.Value.ValueKind != JsonValueKind.String)
                {
                    headers = EmptyHeaders;
                    return false;
                }

                dict[prop.Name] = prop.Value.GetString()!;
            }

            headers = dict.ToFrozenDictionary(StringComparer.Ordinal);
            return true;
        }
        catch (JsonException)
        {
            headers = EmptyHeaders;
            return false;
        }
    }
}

/// <summary>Lock-free bounded object pool for per-call reusable ADO.NET parameter arrays.</summary>
internal sealed class FixedObjectPool<T>(int capacity) where T : class
{
    private readonly T?[] _slots = new T?[capacity];

    public T? TryRent()
    {
        var slots = _slots;
        var len = slots.Length;
        var start = Environment.CurrentManagedThreadId & 0x7FFFFFFF;
        for (var i = 0; i < len; i++)
        {
            var idx = (start + i) % len;
            var item = Volatile.Read(ref slots[idx]);
            if (item is not null && ReferenceEquals(Interlocked.CompareExchange(ref slots[idx], null, item), item))
            {
                return item;
            }
        }

        return null;
    }

    public void Return(T item)
    {
        var slots = _slots;
        var len = slots.Length;
        var start = Environment.CurrentManagedThreadId & 0x7FFFFFFF;
        for (var i = 0; i < len; i++)
        {
            var idx = (start + i) % len;
            if (Volatile.Read(ref slots[idx]) is null
                && Interlocked.CompareExchange(ref slots[idx], item, null) is null)
            {
                return;
            }
        }
    }
}

/// <summary>Shared raw ADO.NET data-reader materialization helpers across SQL providers.</summary>
internal static class DapperAdoReaderHelpers
{
    public static async Task<IReadOnlyList<ClaimedOutboxDelivery>> ReadClaimedDeliveriesAsync(
        System.Data.Common.DbDataReader reader,
        CancellationToken cancellationToken)
    {
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return [];
        }

        var claimed = new List<ClaimedOutboxDelivery>
        {
            DapperEnvelopeMapper.ReadClaimedOutboxDelivery(reader),
        };

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            claimed.Add(DapperEnvelopeMapper.ReadClaimedOutboxDelivery(reader));
        }

        return claimed;
    }

    public static async Task<List<Guid>?> CollectLostIdsFromReaderAsync(
        System.Data.Common.DbDataReader reader,
        IReadOnlyList<OutboxLeaseRef> deliveries,
        int offset,
        int chunkCount,
        List<Guid>? lost,
        CancellationToken cancellationToken)
    {
        var rented = System.Buffers.ArrayPool<Guid>.Shared.Rent(Math.Max(chunkCount, 16));
        var updatedCount = 0;
        try
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var id = reader.GetGuid(0);
                if (updatedCount == rented.Length)
                {
                    var grown = System.Buffers.ArrayPool<Guid>.Shared.Rent(rented.Length * 2);
                    Array.Copy(rented, grown, updatedCount);
                    System.Buffers.ArrayPool<Guid>.Shared.Return(rented);
                    rented = grown;
                }

                rented[updatedCount++] = id;
            }

            if (updatedCount == 0)
            {
                lost ??= new List<Guid>(chunkCount);
                for (var i = 0; i < chunkCount; i++)
                {
                    lost.Add(deliveries[offset + i].DeliveryId);
                }

                return lost;
            }

            if (updatedCount == chunkCount)
            {
                if (chunkCount != 1 || rented[0] == deliveries[offset].DeliveryId)
                {
                    return lost;
                }
            }

            var updatedSet = new HashSet<Guid>(updatedCount);
            for (var i = 0; i < updatedCount; i++)
            {
                updatedSet.Add(rented[i]);
            }

            for (var i = 0; i < chunkCount; i++)
            {
                var deliveryId = deliveries[offset + i].DeliveryId;
                if (!updatedSet.Contains(deliveryId))
                {
                    lost ??= [];
                    lost.Add(deliveryId);
                }
            }

            return lost;
        }
        finally
        {
            System.Buffers.ArrayPool<Guid>.Shared.Return(rented);
        }
    }
}

internal static class DapperConflictRetry
{
    /// <summary>Must match <c>MessagingCleanupService.DeadlockRetryExhaustedDataKey</c>.</summary>
    internal const string DeadlockRetryExhaustedDataKey = "Aster.Messaging.Persistence.DeadlockRetryExhausted";

    private const int MaxAttempts = 4; // 1 initial + 3 retries

    public static bool IsDeadlockRetryExhausted(Exception exception) =>
        exception is MessagingException && exception.Data[DeadlockRetryExhaustedDataKey] is true;

    public static MessagingException CreateDeadlockRetryExhaustedException(string providerName, string operation, Exception innerException)
    {
        var ex = new MessagingException(
            $"Dapper {providerName} outbox store '{operation}' failed after exhausting deadlock retries.",
            innerException);
        ex.Data[DeadlockRetryExhaustedDataKey] = true;
        return ex;
    }

    public static async Task<T> ExecuteAsync<T>(
        IDapperPersistenceProvider provider,
        string operation,
        TimeProvider timeProvider,
        ILogger logger,
        Func<CancellationToken, Task<T>> action,
        CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                return await action(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (provider.IsTransientConflict(ex))
            {
                if (attempt >= MaxAttempts)
                {
                    DapperLog.TransientConflictExhausted(logger, provider.ProviderName, operation, attempt);
                    throw CreateDeadlockRetryExhaustedException(provider.ProviderName, operation, ex);
                }

                var baseMs = attempt switch
                {
                    1 => 50,
                    2 => 100,
                    _ => 200,
                };
                var jitteredMs = (int)Math.Max(1, Math.Round(baseMs * (0.5 + Random.Shared.NextDouble()), MidpointRounding.AwayFromZero));
                DapperLog.TransientConflictRetried(logger, provider.ProviderName, operation, attempt, jitteredMs);
                await Task.Delay(TimeSpan.FromMilliseconds(jitteredMs), timeProvider, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
