using System.Text.RegularExpressions;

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

    public static Guid NewSequentialGuid()
    {
#if NET9_0_OR_GREATER
        return Guid.CreateVersion7();
#else
        return Guid.NewGuid();
#endif
    }
}
