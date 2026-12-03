using System.Net;
using System.Security.Authentication;
using System.Text;
using System.Text.RegularExpressions;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis;

internal sealed record ResolvedRedisSecurity(
    string? User,
    string? Password,
    bool UseTls,
    string? TlsHost,
    string? CaCertificatePath,
    string? ClientCertificatePath,
    string? ClientCertificatePassword,
    bool AllowPlaintextCredentials)
{
    public override string ToString() =>
        $"ResolvedRedisSecurity {{ User = {(string.IsNullOrEmpty(User) ? "<none>" : User)}, Password = {(string.IsNullOrEmpty(Password) ? "<none>" : "[REDACTED]")}, UseTls = {UseTls}, TlsHost = {TlsHost}, CaCertificatePath = {CaCertificatePath}, ClientCertificatePath = {ClientCertificatePath}, ClientCertificatePassword = {(string.IsNullOrEmpty(ClientCertificatePassword) ? "<none>" : "[REDACTED]")}, AllowPlaintextCredentials = {AllowPlaintextCredentials} }}";
}

internal static partial class RedisValidation
{
    public const int MaxKeyPrefixLength = 32;
    public const int MaxClientNameLength = 64;
    public const int MaxStreamKeyUtf8Bytes = 512;
    public const int MaxHeaderCount = 64;
    public const int MaxHeaderKeyLength = 128;
    public const int MaxHeaderValueLength = 4096;
    public const int MaxMessageIdLength = 128;
    public const int MaxMessageTypeLength = 256;
    public const int MaxMetadataLength = 256;
    public const int ReservedHeaderBudgetBytes = 8_192;

    private const string AsterReservedPrefix = "aster-";
    private const string TraceParentHeader = "traceparent";
    private const string TraceStateHeader = "tracestate";

    [GeneratedRegex("^[a-z0-9]+([.-][a-z0-9]+)*$", RegexOptions.Compiled)]
    private static partial Regex KeyPrefixRegex();

    [GeneratedRegex("^[A-Za-z0-9._-]+$", RegexOptions.Compiled)]
    private static partial Regex ClientNameRegex();

    public static string ValidateKeyPrefix(string? value)
    {
        if (string.IsNullOrEmpty(value) || value.Length > MaxKeyPrefixLength || !KeyPrefixRegex().IsMatch(value))
        {
            throw new ArgumentException(
                $"KeyPrefix must be 1 to {MaxKeyPrefixLength} characters matching '^[a-z0-9]+([.-][a-z0-9]+)*$'.",
                nameof(value));
        }

        return value;
    }

    public static string? ValidateClientName(string? value)
    {
        if (value is null)
        {
            return null;
        }

        if (value.Length == 0 || value.Length > MaxClientNameLength || !ClientNameRegex().IsMatch(value))
        {
            throw new ArgumentException(
                $"ClientName must be null or 1 to {MaxClientNameLength} characters matching '^[A-Za-z0-9._-]+$'.",
                nameof(value));
        }

        return value;
    }

    public static int ValidateDatabase(int value)
    {
        if (value is < 0 or > 255)
        {
            throw new ArgumentOutOfRangeException(nameof(value), value, "Database must be between 0 and 255.");
        }

        return value;
    }

    public static TimeSpan ValidateRange(TimeSpan value, TimeSpan min, TimeSpan max, string paramName)
    {
        if (value < min || value > max)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                value,
                $"{paramName} must be between {min} and {max}.");
        }

        return value;
    }

    public static TimeSpan ValidateTrimInterval(TimeSpan value)
    {
        if (value == TimeSpan.Zero)
        {
            return value;
        }

        return ValidateRange(value, TimeSpan.FromSeconds(5), TimeSpan.FromHours(1), nameof(value));
    }

    public static int ValidateRange(int value, int min, int max, string paramName)
    {
        if (value is var v && (v < min || v > max))
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                value,
                $"{paramName} must be between {min} and {max}.");
        }

        return value;
    }

    public static long? ValidateDeadLetterMaxLength(long? value)
    {
        if (value is not null && (value.Value < 1_000 || value.Value > 1_000_000_000))
        {
            throw new ArgumentOutOfRangeException(
                nameof(value),
                value,
                "DeadLetterMaxLength must be null or between 1,000 and 1,000,000,000.");
        }

        return value;
    }

    public static IReadOnlyList<RedisEndpointSpec> ParseAndValidateEndpoints(string? endpoints)
    {
        if (string.IsNullOrWhiteSpace(endpoints))
        {
            throw new MessagingConfigurationException(["Redis EndPoints cannot be null or empty."]);
        }

        var rawParts = endpoints.Split(',');
        var parsed = new List<RedisEndpointSpec>(rawParts.Length);

        for (var i = 0; i < rawParts.Length; i++)
        {
            var entry = rawParts[i].Trim();
            if (entry.Length == 0)
            {
                throw new MessagingConfigurationException(["Redis EndPoints must not contain empty entries."]);
            }

            if (entry.IndexOfAny(['@', '=', '?', '/', '\\', ';']) >= 0
                || entry.Contains("://", StringComparison.Ordinal)
                || ContainsWhitespace(entry))
            {
                throw new MessagingConfigurationException(
                    ["Redis EndPoints entries must be bare 'host:port' or '[ipv6]:port' values without credentials or options."]);
            }

            string host;
            string portPart;

            if (entry[0] == '[')
            {
                var closeBracket = entry.IndexOf(']');
                if (closeBracket <= 1 || closeBracket + 1 >= entry.Length || entry[closeBracket + 1] != ':')
                {
                    throw new MessagingConfigurationException(
                        ["Redis EndPoints IPv6 entry must follow '[ipv6]:port' format."]);
                }

                host = entry[1..closeBracket];
                portPart = entry[(closeBracket + 2)..];
                if (!IPAddress.TryParse(host, out _))
                {
                    throw new MessagingConfigurationException(["Redis EndPoints entry contains an invalid IPv6 host."]);
                }
            }
            else
            {
                var colon = entry.IndexOf(':');
                if (colon <= 0 || colon != entry.LastIndexOf(':'))
                {
                    throw new MessagingConfigurationException(
                        ["Redis EndPoints entry must specify 'host:port'."]);
                }

                host = entry[..colon];
                portPart = entry[(colon + 1)..];
            }

            if (host.Length == 0
                || !int.TryParse(portPart, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var port)
                || port is < 1 or > 65_535)
            {
                throw new MessagingConfigurationException(
                    ["Redis EndPoints port must be an integer between 1 and 65535."]);
            }

            parsed.Add(new RedisEndpointSpec(host, port));
        }

        return parsed;
    }

    public static string FormatContractStreamKey(string keyPrefix, MessageContractId contract)
    {
        if (string.IsNullOrEmpty(contract.Name) || contract.Name.Contains('{') || contract.Name.Contains('}'))
        {
            throw new MessagingConfigurationException(
                ["Redis contract name must be non-empty and cannot contain '{' or '}'."]);
        }

        if (contract.Version < 1)
        {
            throw new MessagingConfigurationException(["Message schema version must be at least 1."]);
        }

        var key = $"{{{keyPrefix}}}:{{c:{contract.Name}/v{contract.Version}}}";
        ValidateStreamKeyBytes(key, "contract");
        return key;
    }

    public static string FormatEndpointStreamKey(string keyPrefix, string endpointName)
    {
        ValidateEndpointNameForKey(endpointName);
        var key = $"{{{keyPrefix}}}:{{e:{endpointName}}}";
        ValidateStreamKeyBytes(key, "endpoint");
        return key;
    }

    public static string FormatDeadLetterStreamKey(string keyPrefix, string endpointName)
    {
        ValidateEndpointNameForKey(endpointName);
        var key = $"{{{keyPrefix}}}:{{e:{endpointName}}}:dlq";
        ValidateStreamKeyBytes(key, "dead-letter");
        return key;
    }

    public static void ValidateEndpointNameForKey(string? endpointName)
    {
        if (string.IsNullOrWhiteSpace(endpointName)
            || endpointName.Contains('{')
            || endpointName.Contains('}')
            || ContainsControlChar(endpointName))
        {
            throw new MessagingConfigurationException(
                ["Redis endpoint name must be non-empty and cannot contain '{', '}', or control characters."]);
        }
    }

    public static ResolvedRedisSecurity? ResolveAndValidateSecurity(
        IReadOnlyList<RedisEndpointSpec> endpoints,
        RedisSecurityOptions? security)
    {
        if (endpoints.Count == 0)
        {
            throw new MessagingConfigurationException(["Redis EndPoints must be configured before calling Start."]);
        }

        var errors = new List<string>();

        string? password = null;
        if (security?.PasswordProvider is { } passwordProvider)
        {
            password = passwordProvider();
            if (password is not null && string.IsNullOrWhiteSpace(password))
            {
                errors.Add("Redis password resolved by PasswordProvider cannot be empty or whitespace.");
            }
        }

        if (security?.User is not null && string.IsNullOrWhiteSpace(security.User))
        {
            errors.Add("Redis Security User cannot be empty or whitespace.");
        }

        var hasCredentials = !string.IsNullOrEmpty(password) || !string.IsNullOrEmpty(security?.User);
        if (hasCredentials && security is { UseTls: false, AllowPlaintextCredentials: false })
        {
            errors.Add("Redis credentials require UseTls = true or explicit AllowPlaintextCredentials = true.");
        }

        if (security is not null && !security.UseTls)
        {
            if (!string.IsNullOrWhiteSpace(security.CaCertificatePath)
                || !string.IsNullOrWhiteSpace(security.ClientCertificatePath)
                || !string.IsNullOrWhiteSpace(security.TlsHost))
            {
                errors.Add("TLS certificate or TlsHost options require UseTls = true.");
            }
        }

        string? clientCertPassword = null;
        if (security is { UseTls: true } && !string.IsNullOrWhiteSpace(security.ClientCertificatePath))
        {
            clientCertPassword = security.ClientCertificatePasswordProvider?.Invoke();
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }

        if (security is null)
        {
            return null;
        }

        return new ResolvedRedisSecurity(
            security.User,
            password,
            security.UseTls,
            security.TlsHost,
            security.CaCertificatePath,
            security.ClientCertificatePath,
            clientCertPassword,
            security.AllowPlaintextCredentials);
    }

    public static ConfigurationOptions BuildConfigurationOptions(
        IReadOnlyList<RedisEndpointSpec> endpoints,
        ResolvedRedisSecurity? security,
        int database,
        string? clientName,
        TimeSpan connectTimeout,
        TimeSpan publishTimeout,
        bool allowAdmin)
    {
        if (endpoints.Count == 0)
        {
            throw new MessagingConfigurationException(["Redis EndPoints must be configured before calling Start."]);
        }

        var options = new ConfigurationOptions
        {
            DefaultDatabase = database,
            ClientName = clientName,
            ConnectTimeout = (int)connectTimeout.TotalMilliseconds,
            SyncTimeout = (int)publishTimeout.TotalMilliseconds,
            AsyncTimeout = (int)publishTimeout.TotalMilliseconds,
            BacklogPolicy = BacklogPolicy.FailFast,
            AbortOnConnectFail = false,
            AllowAdmin = allowAdmin,
            User = security?.User,
            Password = security?.Password,
        };

        for (var i = 0; i < endpoints.Count; i++)
        {
            options.EndPoints.Add(endpoints[i].Host, endpoints[i].Port);
        }

        if (security is { UseTls: true })
        {
            options.Ssl = true;
            options.SslHost = security.TlsHost;
            options.CheckCertificateRevocation = true;
            options.SslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13;

            if (!string.IsNullOrWhiteSpace(security.CaCertificatePath))
            {
                options.TrustIssuer(security.CaCertificatePath);
            }

            if (!string.IsNullOrWhiteSpace(security.ClientCertificatePath))
            {
                options.SetUserPfxCertificate(security.ClientCertificatePath, security.ClientCertificatePassword);
            }
        }

        return options;
    }

    public static void ValidateOutgoingEnvelope(MessageEnvelope envelope, int maxMessageBytes, int maxPayloadBytes)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        if (envelope.Body.Length > maxPayloadBytes)
        {
            throw new ArgumentException(
                $"Message body size ({envelope.Body.Length} bytes) exceeds MaxPayloadBytes ({maxPayloadBytes}).",
                nameof(envelope));
        }

        ValidateRequiredString(envelope.MessageId, MaxMessageIdLength, nameof(envelope.MessageId));
        ValidateRequiredString(envelope.MessageType, MaxMessageTypeLength, nameof(envelope.MessageType));

        if (envelope.SchemaVersion < 1)
        {
            throw new ArgumentException("SchemaVersion must be at least 1.", nameof(envelope));
        }

        ValidateRequiredString(envelope.ContentType, MaxMetadataLength, nameof(envelope.ContentType));
        ValidateOptionalString(envelope.CorrelationId, MaxMetadataLength, nameof(envelope.CorrelationId));
        ValidateOptionalString(envelope.CausationId, MaxMetadataLength, nameof(envelope.CausationId));
        ValidateOptionalString(envelope.TraceParent, MaxMetadataLength, nameof(envelope.TraceParent));
        ValidateOptionalString(envelope.TenantId, MaxMetadataLength, nameof(envelope.TenantId));
        ValidateOptionalString(envelope.PartitionKey, MaxMetadataLength, nameof(envelope.PartitionKey));

        ArgumentNullException.ThrowIfNull(envelope.Headers);
        if (envelope.Headers.Count > MaxHeaderCount)
        {
            throw new ArgumentException(
                $"Header count ({envelope.Headers.Count}) exceeds maximum allowed ({MaxHeaderCount}).",
                nameof(envelope));
        }

        long estimatedWireBytes = envelope.Body.Length
            + Encoding.UTF8.GetByteCount(envelope.MessageId)
            + Encoding.UTF8.GetByteCount(envelope.MessageType)
            + Encoding.UTF8.GetByteCount(envelope.ContentType)
            + (envelope.CorrelationId is null ? 0 : Encoding.UTF8.GetByteCount(envelope.CorrelationId))
            + (envelope.CausationId is null ? 0 : Encoding.UTF8.GetByteCount(envelope.CausationId))
            + (envelope.TraceParent is null ? 0 : Encoding.UTF8.GetByteCount(envelope.TraceParent))
            + (envelope.TenantId is null ? 0 : Encoding.UTF8.GetByteCount(envelope.TenantId))
            + (envelope.PartitionKey is null ? 0 : Encoding.UTF8.GetByteCount(envelope.PartitionKey))
            + 128;

        foreach (var kvp in envelope.Headers)
        {
            if (string.IsNullOrEmpty(kvp.Key) || kvp.Key.Length > MaxHeaderKeyLength || ContainsControlChar(kvp.Key))
            {
                throw new ArgumentException(
                    $"Header key must be 1..{MaxHeaderKeyLength} characters without control characters.",
                    nameof(envelope));
            }

            if (IsReservedEnvelopeHeader(kvp.Key))
            {
                throw new ArgumentException($"Header key '{kvp.Key}' is reserved and cannot be used.", nameof(envelope));
            }

            if (kvp.Value is null || kvp.Value.Length > MaxHeaderValueLength || ContainsControlChar(kvp.Value))
            {
                throw new ArgumentException(
                    $"Header value must be at most {MaxHeaderValueLength} characters without control characters.",
                    nameof(envelope));
            }

            estimatedWireBytes += Encoding.UTF8.GetByteCount(kvp.Key) + Encoding.UTF8.GetByteCount(kvp.Value) + 8;
        }

        if (estimatedWireBytes > maxMessageBytes)
        {
            throw new ArgumentException(
                $"Estimated message wire size ({estimatedWireBytes} bytes) exceeds MaxMessageBytes ({maxMessageBytes}).",
                nameof(envelope));
        }
    }

    public static EndpointDefinition ValidateEndpoint(EndpointDefinition endpoint, string transportName, string keyPrefix)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ValidateEndpointNameForKey(endpoint.Name);

        if (!string.Equals(endpoint.TransportName, transportName, StringComparison.Ordinal))
        {
            throw new MessagingConfigurationException(
                [$"Endpoint '{endpoint.Name}' belongs to transport '{endpoint.TransportName}' rather than '{transportName}'."]);
        }

        if (endpoint.Temporary)
        {
            throw new NotSupportedException("RedisTransport does not support Temporary endpoints.");
        }

        if (endpoint.RedeliveryIntervals.Count > 0)
        {
            throw new NotSupportedException("RedisTransport does not support delayed redelivery.");
        }

        _ = FormatEndpointStreamKey(keyPrefix, endpoint.Name);
        _ = FormatDeadLetterStreamKey(keyPrefix, endpoint.Name);

        if (endpoint.MessageTypes is not null)
        {
            for (var i = 0; i < endpoint.MessageTypes.Count; i++)
            {
                _ = FormatContractStreamKey(keyPrefix, endpoint.MessageTypes[i]);
            }
        }

        return endpoint;
    }

    private static bool IsReservedEnvelopeHeader(string key) =>
        key.StartsWith(AsterReservedPrefix, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, TraceParentHeader, StringComparison.OrdinalIgnoreCase)
        || (string.Equals(key, TraceStateHeader, StringComparison.OrdinalIgnoreCase)
            && !string.Equals(key, TraceStateHeader, StringComparison.Ordinal));

    private static void ValidateStreamKeyBytes(string key, string kind)
    {
        var byteCount = Encoding.UTF8.GetByteCount(key);
        if (byteCount > MaxStreamKeyUtf8Bytes)
        {
            throw new MessagingConfigurationException(
                [$"Formatted Redis {kind} stream key exceeds maximum {MaxStreamKeyUtf8Bytes} UTF-8 bytes ({byteCount})."]);
        }
    }

    private static void ValidateRequiredString(string? value, int maxLength, string fieldName)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > maxLength || ContainsControlChar(value))
        {
            throw new ArgumentException(
                $"{fieldName} must be 1..{maxLength} non-whitespace characters without control characters.",
                fieldName);
        }
    }

    private static void ValidateOptionalString(string? value, int maxLength, string fieldName)
    {
        if (value is not null && (value.Length > maxLength || ContainsControlChar(value)))
        {
            throw new ArgumentException(
                $"{fieldName} must be at most {maxLength} characters without control characters.",
                fieldName);
        }
    }

    private static bool ContainsWhitespace(string value)
    {
        for (var i = 0; i < value.Length; i++)
        {
            if (char.IsWhiteSpace(value[i]))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool ContainsControlChar(string value)
    {
        for (var i = 0; i < value.Length; i++)
        {
            if (char.IsControl(value[i]))
            {
                return true;
            }
        }

        return false;
    }
}
