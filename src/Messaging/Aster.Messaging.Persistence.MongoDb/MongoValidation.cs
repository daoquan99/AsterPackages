using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using Aster.Messaging;
using Microsoft.Extensions.Logging;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal static partial class MongoValidation
{
    public const int MaxNamespaceUtf8Bytes = 120;
    public const int MaxMessageIdLength = 128;
    public const int MaxErrorLength = 4000;
    public const int MaxNotBeforeDays = 365;
    public const int MaxSagaDataBytes = 1024 * 1024;
    public const int MaxBatchDeliveries = 5000;
    public const int MaxBatchPublishMessages = 1000;
    public const int BatchChunkSize = 500;
    public const int MaxAdminQueryCount = 1000;
    public const double SafeAttemptTimeoutSecondsThreshold = 50.0;

    [GeneratedRegex("^[A-Za-z0-9_-]{1,63}$", RegexOptions.CultureInvariant)]
    private static partial Regex DatabaseNameRegex();

    [GeneratedRegex("^[a-z0-9_]{1,32}$", RegexOptions.CultureInvariant)]
    private static partial Regex CollectionPrefixRegex();

    public static string ValidateDatabaseName(string? value, string paramName)
    {
        if (string.IsNullOrWhiteSpace(value) || !DatabaseNameRegex().IsMatch(value))
        {
            throw new ArgumentException("DatabaseName must match ^[A-Za-z0-9_-]{1,63}$.", paramName);
        }

        return value;
    }

    public static string ValidateCollectionPrefix(string value, string paramName)
    {
        ArgumentNullException.ThrowIfNull(value, paramName);
        if (!CollectionPrefixRegex().IsMatch(value))
        {
            throw new ArgumentException("CollectionPrefix must match ^[a-z0-9_]{1,32}$.", paramName);
        }

        return value;
    }

    public static string? ValidateOptionalTransportName(string? value, string paramName)
        => ValidateOptionalPrintableText(value, maxLength: 128, "Transport name", paramName);

    public static string? ValidateOptionalDestination(string? value, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        try
        {
            return new EndpointAddress(value).Name;
        }
        catch (ArgumentException ex)
        {
            throw new ArgumentException(ex.Message, paramName, ex);
        }
    }

    private static string? ValidateOptionalPrintableText(string? value, int maxLength, string fieldName, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(value) || value.Length > maxLength || ContainsControlChar(value))
        {
            throw new ArgumentException($"{fieldName} must be 1..{maxLength} printable non-whitespace characters.", paramName);
        }

        return value;
    }

    public static TimeSpan? ValidateOptionalHourlyRetention(TimeSpan? value, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        if (value.Value < TimeSpan.FromHours(1) || value.Value.TotalSeconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(paramName, value, "Retention must be at least 1 hour and within 32-bit second range.");
        }

        return value;
    }

    public static TimeSpan? ValidateOptionalPositiveRetention(TimeSpan? value, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        if (value.Value <= TimeSpan.Zero || value.Value.TotalSeconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(paramName, value, "Retention must be positive and within 32-bit second range.");
        }

        return value;
    }

    public static TimeSpan ValidateReplayHorizon(TimeSpan value, string paramName)
    {
        if (value <= TimeSpan.Zero || value > TimeSpan.FromDays(3650))
        {
            throw new ArgumentOutOfRangeException(paramName, value, "ReplayHorizon must be positive and at most 3650 days.");
        }

        return value;
    }

    public static DateTimeOffset? ValidateNotBefore(DateTimeOffset? notBefore, DateTimeOffset nowUtc)
    {
        if (notBefore is null)
        {
            return null;
        }

        var utc = notBefore.Value.ToUniversalTime();
        if (utc - nowUtc > TimeSpan.FromDays(MaxNotBeforeDays))
        {
            throw new ArgumentOutOfRangeException(nameof(notBefore), notBefore, "NotBefore cannot exceed 365 days in the future.");
        }

        return utc;
    }

    public static void ValidateCollectionNamespaces(string? databaseName, string collectionPrefix)
    {
        if (string.IsNullOrWhiteSpace(databaseName) || !DatabaseNameRegex().IsMatch(databaseName))
        {
            throw new MessagingConfigurationException(["AsterMongoMessagingOptions.DatabaseName must be configured and match ^[A-Za-z0-9_-]{1,63}$."]);
        }

        if (string.IsNullOrEmpty(collectionPrefix) || !CollectionPrefixRegex().IsMatch(collectionPrefix))
        {
            throw new MessagingConfigurationException(["AsterMongoMessagingOptions.CollectionPrefix must match ^[a-z0-9_]{1,32}$."]);
        }

        ValidateNamespaceByteLimit(databaseName, collectionPrefix + MongoCollectionNames.OutboxSuffix);
        ValidateNamespaceByteLimit(databaseName, collectionPrefix + MongoCollectionNames.InboxSuffix);
        ValidateNamespaceByteLimit(databaseName, collectionPrefix + MongoCollectionNames.SagasSuffix);
    }

    public static void ValidateNamespaceByteLimit(string databaseName, string collectionName)
    {
        var ns = $"{databaseName}.{collectionName}";
        if (Encoding.UTF8.GetByteCount(ns) > MaxNamespaceUtf8Bytes)
        {
            throw new MessagingConfigurationException([$"MongoDB collection namespace exceeds {MaxNamespaceUtf8Bytes} UTF-8 bytes."]);
        }
    }

    public static Guid NewSequentialGuid()
    {
#if NET9_0_OR_GREATER
        return Guid.CreateVersion7();
#else
        return Guid.NewGuid();
#endif
    }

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

    public static IReadOnlyList<string> ResolveTargetTransports(
        IList<string>? optionTransports,
        string? defaultTransport,
        IReadOnlyDictionary<string, string>? canonicalTransports = null)
    {
        IReadOnlyList<string> requested;
        if (optionTransports is { Count: > 0 })
        {
            requested = (IReadOnlyList<string>)optionTransports;
        }
        else if (!string.IsNullOrWhiteSpace(defaultTransport))
        {
            requested = [defaultTransport];
        }
        else
        {
            throw new InvalidOperationException("At least one target transport must be specified in MongoOutboxPublishOptions.Transports or AsterMongoMessagingOptions.DefaultTransport.");
        }

        var result = new List<string>(requested.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var raw in requested)
        {
            if (string.IsNullOrWhiteSpace(raw) || raw.Length > 128 || ContainsControlChar(raw))
            {
                throw new ArgumentException("Transport names in MongoOutboxPublishOptions.Transports must be non-empty printable strings <= 128 chars.", nameof(optionTransports));
            }

            var resolved = raw;
            if (canonicalTransports is not null)
            {
                if (!canonicalTransports.TryGetValue(raw, out var canonical))
                {
                    throw new ArgumentException($"Transport '{raw}' is not registered in the messaging topology.", nameof(optionTransports));
                }

                resolved = canonical;
            }

            if (seen.Add(resolved))
            {
                result.Add(resolved);
            }
        }

        return result;
    }

    public static string TruncateError(string error)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (error.Length == 0)
        {
            return string.Empty;
        }

        return error.Length <= MaxErrorLength ? error : error[..MaxErrorLength];
    }

    public static bool IsDuplicateKeyException(Exception exception)
    {
        if (exception is MongoWriteException mwe)
        {
            return mwe.WriteError?.Category == ServerErrorCategory.DuplicateKey || mwe.WriteError?.Code == 11000;
        }

        if (exception is MongoBulkWriteException mbwe)
        {
            return mbwe.WriteErrors is { Count: > 0 } &&
                   mbwe.WriteErrors.Any(e => e.Category == ServerErrorCategory.DuplicateKey || e.Code == 11000);
        }

        if (exception is MongoCommandException mce)
        {
            return mce.Code == 11000;
        }

        return false;
    }

    private static bool ContainsControlChar(string value)
    {
        foreach (var ch in value)
        {
            if (char.IsControl(ch))
            {
                return true;
            }
        }

        return false;
    }
}

internal static class MongoCollectionNames
{
    public const string OutboxSuffix = "outbox";
    public const string InboxSuffix = "inbox";
    public const string SagasSuffix = "sagas";

    public static string Outbox(string prefix) => prefix + OutboxSuffix;
    public static string Inbox(string prefix) => prefix + InboxSuffix;
    public static string Sagas(string prefix) => prefix + SagasSuffix;
}

internal static class MongoTransactionHelper
{
    private const int MaxCommitRetries = 3;

    public static async Task CommitWithUnknownResultRetryAsync(
        IClientSessionHandle session,
        ILogger logger,
        Action<ILogger, int, int> logRetry)
    {
        for (var retry = 0; ; retry++)
        {
            try
            {
                await session.CommitTransactionAsync(CancellationToken.None).ConfigureAwait(false);
                return;
            }
            catch (MongoException ex) when (ex.HasErrorLabel("UnknownTransactionCommitResult") && retry < MaxCommitRetries)
            {
                logRetry(logger, retry + 1, MaxCommitRetries);
            }
        }
    }

    public static async Task TryAbortTransactionAsync(IClientSessionHandle session)
    {
        if (!session.IsInTransaction)
        {
            return;
        }

        try
        {
            await session.AbortTransactionAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (MongoException)
        {
            // Best-effort abort.
        }
    }
}
