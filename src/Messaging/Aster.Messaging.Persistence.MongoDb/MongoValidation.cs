using System.Text;
using System.Text.RegularExpressions;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal static partial class MongoValidation
{
    public const int MaxNamespaceUtf8Bytes = 120;
    public const int MaxErrorLength = 4000;
    public const int MaxNotBeforeDays = 365;
    public const int MaxSagaDataBytes = 1024 * 1024;
    public const int MaxBatchDeliveries = 5000;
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
        => ValidateOptionalPrintableText(value, maxLength: 256, "Destination", paramName);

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

        ValidateNamespaceByteLimit(databaseName, collectionPrefix + MongoCollectionNames.OutboxDeliveriesSuffix);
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

    public static IReadOnlyList<string> ResolveTargetTransports(IList<string>? optionTransports, string? defaultTransport)
    {
        if (optionTransports is { Count: > 0 })
        {
            var result = new List<string>(optionTransports.Count);
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var t in optionTransports)
            {
                if (string.IsNullOrWhiteSpace(t) || t.Length > 128 || ContainsControlChar(t))
                {
                    throw new ArgumentException("Transport names in MongoOutboxPublishOptions.Transports must be non-empty printable strings <= 128 chars.", nameof(optionTransports));
                }

                if (seen.Add(t))
                {
                    result.Add(t);
                }
            }

            return result;
        }

        if (!string.IsNullOrWhiteSpace(defaultTransport))
        {
            return [defaultTransport];
        }

        throw new InvalidOperationException("At least one target transport must be specified in MongoOutboxPublishOptions.Transports or AsterMongoMessagingOptions.DefaultTransport.");
    }

    public static string? TruncateError(string? error)
    {
        if (string.IsNullOrEmpty(error))
        {
            return null;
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
    public const string OutboxDeliveriesSuffix = "outbox_deliveries";
    public const string InboxSuffix = "inbox";
    public const string SagasSuffix = "sagas";

    public static string OutboxDeliveries(string prefix) => prefix + OutboxDeliveriesSuffix;
    public static string Inbox(string prefix) => prefix + InboxSuffix;
    public static string Sagas(string prefix) => prefix + SagasSuffix;
}
