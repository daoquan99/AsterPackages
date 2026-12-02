using System.Data.Common;
using System.Text;
using System.Text.RegularExpressions;
using Npgsql;

namespace Aster.Messaging.Persistence.PostgreSql;

internal static partial class PostgreSqlSchemaValidation
{
    public const string DefaultSchema = "messaging";
    public const int MaxIdentifierBytes = 63;
    public const int MaxErrorLength = 4000;

    [GeneratedRegex(@"\A[A-Za-z_][A-Za-z0-9_]{0,62}\z", RegexOptions.CultureInvariant)]
    private static partial Regex SchemaNameRegex();

    public static string ValidateSchema(string schema, string paramName)
    {
        ArgumentNullException.ThrowIfNull(schema, paramName);

        if (!SchemaNameRegex().IsMatch(schema)
            || Encoding.UTF8.GetByteCount(schema) > MaxIdentifierBytes)
        {
            throw new ArgumentException(
                "PostgreSQL schema name must match '\\A[A-Za-z_][A-Za-z0-9_]{0,62}\\z' and fit within 63 UTF-8 bytes.",
                paramName);
        }

        return schema;
    }

    public static string QuoteIdentifier(string identifier)
    {
        ValidateSchema(identifier, nameof(identifier));
        return $"\"{identifier.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
    }

    public static string ValidateAndBuildStoreConnectionString(
        string connectionString,
        bool disableEnlist,
        out bool requestedIncludeErrorDetail)
    {
        ArgumentNullException.ThrowIfNull(connectionString);

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw new ArgumentException("PostgreSQL connection string must not be empty.", nameof(connectionString));
        }

        NpgsqlConnectionStringBuilder builder;
        try
        {
            builder = new NpgsqlConnectionStringBuilder(connectionString);
        }
        catch (Exception)
        {
            // Never pass the raw Npgsql parser exception or echo connection string content.
            throw new ArgumentException("PostgreSQL connection string is invalid.", nameof(connectionString));
        }

        if (string.IsNullOrWhiteSpace(builder.Host))
        {
            throw new ArgumentException("PostgreSQL connection string must specify a Host.", nameof(connectionString));
        }

        requestedIncludeErrorDetail = builder.IncludeErrorDetail;

        builder.IncludeErrorDetail = false;
        if (disableEnlist)
        {
            builder.Enlist = false;
        }

        return builder.ConnectionString;
    }

    public static bool IsIncludeErrorDetailExplicitlyFalse(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return false;
        }

        try
        {
            // NpgsqlConnectionStringBuilder.ContainsKey returns true for all known Npgsql keywords even when omitted;
            // inspect the raw parsed keywords via DbConnectionStringBuilder so missing or non-false keys still warn 3504.
            var rawBuilder = new DbConnectionStringBuilder
            {
                ConnectionString = connectionString,
            };

            var hasExplicitFalse = false;
            foreach (string key in rawBuilder.Keys)
            {
                if (!IsIncludeErrorDetailKey(key))
                {
                    continue;
                }

                var rawValue = rawBuilder[key]?.ToString()?.Trim();
                if (!bool.TryParse(rawValue, out var enabled) || enabled)
                {
                    return false;
                }

                hasExplicitFalse = true;
            }

            return hasExplicitFalse;
        }
        catch (Exception)
        {
            return false;
        }
    }

    private static bool IsIncludeErrorDetailKey(string key)
    {
        const string canonical = "includeerrordetail";
        var idx = 0;
        foreach (var ch in key)
        {
            if (char.IsWhiteSpace(ch))
            {
                continue;
            }

            var folded = ch is >= 'A' and <= 'Z' ? (char)(ch + ('a' - 'A')) : ch;
            if (idx >= canonical.Length || folded != canonical[idx])
            {
                return false;
            }

            idx++;
        }

        return idx == canonical.Length;
    }

    public static bool TryNormalizeTarget(
        string connectionString,
        out string normalizedHost,
        out int port,
        out string normalizedDatabase)
    {
        normalizedHost = string.Empty;
        port = 5432;
        normalizedDatabase = string.Empty;

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return false;
        }

        try
        {
            var builder = new NpgsqlConnectionStringBuilder(connectionString);
            normalizedHost = (builder.Host ?? string.Empty).Trim().ToLowerInvariant();
            port = builder.Port > 0 ? builder.Port : 5432;
            normalizedDatabase = (builder.Database ?? string.Empty).Trim();
            return !string.IsNullOrEmpty(normalizedHost) && !string.IsNullOrEmpty(normalizedDatabase);
        }
        catch (Exception)
        {
            return false;
        }
    }

    public static string TruncateError(string? error)
    {
        if (string.IsNullOrEmpty(error))
        {
            return string.Empty;
        }

        return error.Length <= MaxErrorLength ? error : error[..MaxErrorLength];
    }
}
