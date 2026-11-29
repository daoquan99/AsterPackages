using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.SqlServer;

internal static partial class SqlServerSchemaValidation
{
    public const string DefaultSchema = "messaging";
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

    public static string ValidateAndBuildStoreConnectionString(string connectionString, bool disableEnlist)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw new MessagingConfigurationException(["SQL Server connection string must be provided."]);
        }

        try
        {
            var builder = new SqlConnectionStringBuilder(connectionString);
            if (string.IsNullOrWhiteSpace(builder.DataSource))
            {
                throw new MessagingConfigurationException(["SQL Server connection string is missing a server/data source."]);
            }

            if (disableEnlist)
            {
                builder.Enlist = false;
            }

            return builder.ConnectionString;
        }
        catch (MessagingConfigurationException)
        {
            throw;
        }
        catch (Exception)
        {
            // Never leak connection string or credentials via exception message or inner exception.
            throw new MessagingConfigurationException(["SQL Server connection string is invalid."]);
        }
    }

    public static string TruncateError(string error)
    {
        if (string.IsNullOrEmpty(error))
        {
            return string.Empty;
        }

        return error.Length <= MaxErrorLength ? error : error[..MaxErrorLength];
    }
}
