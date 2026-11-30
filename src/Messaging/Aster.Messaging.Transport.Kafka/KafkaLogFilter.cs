using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Pure log sanitization and filtering for librdkafka <see cref="LogMessage"/> diagnostics (tech-design-p6-p9 §3.6, §R1.5 Q1.6).
/// Drops any log line that may contain SASL credentials, TLS private keys, tokens, or secrets.
/// </summary>
internal static class KafkaLogFilter
{
    private const int MaxLoggedValueLength = 256;

    private static readonly string[] SensitiveSubstrings =
    [
        "sasl.",
        "password",
        "ssl.key",
        "ssl_key",
        "ssl.keystore",
        "secret",
        "token",
        "credential",
        "-----begin",
        ".pem",
    ];

    /// <summary>
    /// Filters and formats a librdkafka log message, returning <see langword="null"/> if the message is empty or carries sensitive keywords.
    /// </summary>
    public static (LogLevel Level, string Message)? Format(LogMessage logMessage)
    {
        var raw = logMessage.Message;
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        for (var i = 0; i < SensitiveSubstrings.Length; i++)
        {
            if (raw.Contains(SensitiveSubstrings[i], StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }
        }

        var level = MapLevel(logMessage.Level);
        var facility = SanitizeForLog(logMessage.Facility, 64);
        var name = SanitizeForLog(logMessage.Name, 64);
        var message = SanitizeForLog(raw, MaxLoggedValueLength);
        return (level, $"[{facility}] [{name}] {message}");
    }

    public static LogLevel MapLevel(SyslogLevel level) => level switch
    {
        SyslogLevel.Emergency or SyslogLevel.Alert or SyslogLevel.Critical => LogLevel.Critical,
        SyslogLevel.Error => LogLevel.Error,
        SyslogLevel.Warning or SyslogLevel.Notice => LogLevel.Warning,
        SyslogLevel.Info => LogLevel.Information,
        _ => LogLevel.Debug,
    };

    public static string SanitizeForLog(string? value, int maxLength = 128)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }

        var length = Math.Min(value.Length, maxLength);
        var needsCopy = length < value.Length;
        for (var i = 0; i < length && !needsCopy; i++)
        {
            needsCopy = char.IsControl(value[i]);
        }

        if (!needsCopy)
        {
            return value;
        }

        return string.Create(length, value, static (span, source) =>
        {
            for (var i = 0; i < span.Length; i++)
            {
                var ch = source[i];
                span[i] = char.IsControl(ch) ? '?' : ch;
            }
        });
    }
}
