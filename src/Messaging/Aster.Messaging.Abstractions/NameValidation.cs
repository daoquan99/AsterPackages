namespace Aster.Messaging;

internal static class NameValidation
{
    public const int MaxNameLength = 256;

    /// <summary>
    /// Validates <c>^[a-z0-9]+([.-][a-z0-9]+)*$</c> (or with '_' when <paramref name="allowUnderscore"/> is true), length 1..256.
    /// </summary>
    public static bool IsValidContractOrEndpointName(string name, bool allowUnderscore)
    {
        if (string.IsNullOrEmpty(name) || name.Length > MaxNameLength)
        {
            return false;
        }

        var expectAlphaNum = true;
        for (var i = 0; i < name.Length; i++)
        {
            var c = name[i];
            if (IsLowerAlphaNum(c))
            {
                expectAlphaNum = false;
            }
            else if (!expectAlphaNum && IsSeparator(c, allowUnderscore))
            {
                expectAlphaNum = true;
            }
            else
            {
                return false;
            }
        }

        return !expectAlphaNum;
    }

    private static bool IsLowerAlphaNum(char c) =>
        (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');

    private static bool IsSeparator(char c, bool allowUnderscore) =>
        c == '.' || c == '-' || (allowUnderscore && c == '_');
}
