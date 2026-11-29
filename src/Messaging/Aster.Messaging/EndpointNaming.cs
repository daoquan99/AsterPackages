using System.Text;

namespace Aster.Messaging;

internal static class EndpointNaming
{
    private const string ConsumerSuffix = "Consumer";

    public static string GetDefaultEndpointName(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);

        var name = consumerType.Name;
        var backtickIndex = name.IndexOf('`', StringComparison.Ordinal);
        if (backtickIndex > 0)
        {
            name = name[..backtickIndex];
        }

        if (name.Length > ConsumerSuffix.Length && name.EndsWith(ConsumerSuffix, StringComparison.Ordinal))
        {
            name = name[..^ConsumerSuffix.Length];
        }

        return ToKebabCase(name);
    }

    private static string ToKebabCase(string input)
    {
        var sb = new StringBuilder(input.Length + 8);
        for (var i = 0; i < input.Length; i++)
        {
            var c = input[i];
            if (char.IsUpper(c))
            {
                var hasPrev = i > 0;
                var hasNext = i + 1 < input.Length;
                if (hasPrev)
                {
                    var prev = input[i - 1];
                    var prevIsLowerOrDigit = char.IsLower(prev) || char.IsDigit(prev);
                    var prevIsUpperAndNextIsLower = char.IsUpper(prev) && hasNext && char.IsLower(input[i + 1]);
                    if (prevIsLowerOrDigit || prevIsUpperAndNextIsLower)
                    {
                        sb.Append('-');
                    }
                }

                sb.Append(char.ToLowerInvariant(c));
            }
            else
            {
                sb.Append(char.ToLowerInvariant(c));
            }
        }

        return sb.ToString();
    }
}
