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

    /// <summary>
    /// Creates a unique per-call SQL savepoint identifier (<c>aster_</c> followed by 24 lowercase hex characters;
    /// 30 characters total, within SQL Server's 32-character savepoint limit and PostgreSQL's 63-byte identifier limit).
    /// </summary>
    public static string CreateSavepointName() =>
        string.Create(30, Guid.NewGuid(), static (span, id) =>
        {
            "aster_".CopyTo(span);
            Span<char> hex = stackalloc char[32];
            id.TryFormat(hex, out _, "N");
            hex[..24].CopyTo(span[6..]);
        });
}

internal static class DapperEnvelopeMapper
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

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
