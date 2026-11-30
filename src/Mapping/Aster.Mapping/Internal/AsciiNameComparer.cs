namespace Aster.Mapping.Internal;

/// <summary>
/// Case-insensitive member name comparison that only folds ASCII letters (tech-design-p6-p9 §R1.8).
/// Non-ASCII characters must match exactly, so the runtime and the source generator (which may run on
/// .NET Framework inside the compiler host) agree regardless of the host's Unicode case-folding tables.
/// </summary>
internal static class AsciiNameComparer
{
    public static bool EqualsIgnoreAsciiCase(string left, string right)
    {
        if (left.Length != right.Length)
        {
            return false;
        }

        for (var i = 0; i < left.Length; i++)
        {
            var a = left[i];
            var b = right[i];
            if (a == b)
            {
                continue;
            }

            if (!IsAsciiLetter(a) || !IsAsciiLetter(b) || (a | 0x20) != (b | 0x20))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsAsciiLetter(char c) => (uint)((c | 0x20) - 'a') <= 'z' - 'a';
}
