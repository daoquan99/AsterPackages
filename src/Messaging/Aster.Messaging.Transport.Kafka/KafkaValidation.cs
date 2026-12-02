using System.Collections.Frozen;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Confluent.Kafka;

namespace Aster.Messaging.Transport.Kafka;

internal static partial class KafkaValidation
{
    public const int HeaderBudgetBytes = 327_680;
    public const int MinMaxMessageBytes = 1_376_256;
    public const int MaxMaxMessageBytes = 104_857_600;
    public const int MinProducerBatchSizeBytes = 1024;
    public static readonly TimeSpan MaxProducerLinger = TimeSpan.FromMilliseconds(1000);
    public const int MinPartitionCount = 1;
    public const int MaxPartitionCount = 1_000;
    public const int DefaultPartitionQueueCapacity = 256;
    public const int MinPartitionQueueCapacity = 1;
    public const int MaxPartitionQueueCapacity = 65_536;
    public const int MaxTopicNameLength = 249;
    public const int MaxGroupIdLength = 255;
    public const int MaxHeaderCount = 64;
    public const int MaxHeaderKeyLength = 128;
    public const int MaxHeaderValueLength = 4096;
    public const int MaxMessageIdLength = 128;
    public const int MaxMessageTypeLength = 256;
    public const int MaxShortMetadataLength = 128;
    public const int MaxLongMetadataLength = 256;

    public const string ContractTopicPrefix = "aster.";
    public const string DeadLetterSuffix = ".dead-letter";
    public const string AsterReservedPrefix = "aster-";
    public const string TraceParentHeader = "traceparent";
    public const string TraceStateHeader = "tracestate";

    public static readonly TimeSpan MinCommitInterval = TimeSpan.FromMilliseconds(100);
    public static readonly TimeSpan MaxCommitInterval = TimeSpan.FromSeconds(60);

    private static readonly FrozenSet<string> ForbiddenClientPropertyKeys = new[]
    {
        "bootstrap.servers",
        "group.id",
        "enable.auto.commit",
        "enable.auto.offset.store",
        "acks",
        "enable.idempotence",
        "isolation.level",
        "security.protocol",
        "ssl.key.password",
        "ssl.keystore.password",
        "enable.ssl.certificate.verification",
        "ssl.endpoint.identification.algorithm",
        "message.max.bytes",
        "transactional.id",
        "partition.assignment.strategy",
        "group.instance.id",
        "ssl.key.pem",
        "ssl.certificate.pem",
        "ssl_key",
        "plugin.library.paths",
        "allow.auto.create.topics",
        "auto.offset.reset",
        "ssl.engine.location",
    }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);

    private static readonly FrozenDictionary<string, string> ForbiddenTuningPropertyToTyped =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["linger.ms"] = "ProducerLinger",
            ["queue.buffering.max.ms"] = "ProducerLinger",
            ["batch.size"] = "ProducerBatchSizeBytes",
            ["compression.type"] = "ProducerCompression",
            ["compression.codec"] = "ProducerCompression",
        }.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

    [GeneratedRegex(@"^[a-z0-9]+([.-][a-z0-9]+)*\.?$", RegexOptions.CultureInvariant)]
    private static partial Regex PrefixRegex();

    public static bool IsForbiddenClientProperty(string key) =>
        ForbiddenClientPropertyKeys.Contains(key)
        || ForbiddenTuningPropertyToTyped.ContainsKey(key)
        || key.StartsWith("sasl.", StringComparison.OrdinalIgnoreCase);

    public static (string? SaslPassword, string? SslKeyPassword) ValidateAndResolveSecrets(
        string? bootstrapServers,
        string? clientId,
        string? consumerGroupPrefix,
        KafkaStartupConnectMode startupConnectMode,
        TimeSpan initialConnectRetryDelay,
        TimeSpan publishTimeout,
        int maxMessageBytes,
        int defaultPartitionCount,
        short replicationFactor,
        TimeSpan commitInterval,
        TimeSpan healthInterval,
        KafkaSecurityOptions security,
        IDictionary<string, string> clientProperties,
        out bool debugEnabled,
        TimeSpan? producerLinger = null,
        int? producerBatchSizeBytes = null,
        KafkaCompression producerCompression = KafkaCompression.None,
        int partitionQueueCapacity = DefaultPartitionQueueCapacity)
    {
        var errors = new List<string>();
        debugEnabled = false;

        ValidateBootstrapServers(bootstrapServers, errors);

        if (clientId is not null && (string.IsNullOrWhiteSpace(clientId) || clientId.Length > MaxGroupIdLength || ContainsControlChar(clientId)))
        {
            errors.Add($"ClientId must be 1..{MaxGroupIdLength} non-whitespace characters without control characters.");
        }

        if (consumerGroupPrefix is not null)
        {
            if (consumerGroupPrefix.Length == 0
                || consumerGroupPrefix.Length > MaxGroupIdLength - 16
                || !PrefixRegex().IsMatch(consumerGroupPrefix))
            {
                errors.Add("ConsumerGroupPrefix must match ^[a-z0-9]+([.-][a-z0-9]+)*\\.?$ and leave room for endpoint names.");
            }
        }

        if (!Enum.IsDefined(startupConnectMode))
        {
            errors.Add("StartupConnectMode must be a valid KafkaStartupConnectMode value.");
        }

        if (initialConnectRetryDelay <= TimeSpan.Zero)
        {
            errors.Add("InitialConnectRetryDelay must be greater than zero.");
        }

        if (publishTimeout <= TimeSpan.Zero || publishTimeout.TotalMilliseconds > int.MaxValue)
        {
            errors.Add("PublishTimeout must be greater than zero and fit within 32-bit milliseconds.");
        }

        if (maxMessageBytes is < MinMaxMessageBytes or > MaxMaxMessageBytes)
        {
            errors.Add($"MaxMessageBytes must be between {MinMaxMessageBytes} and {MaxMaxMessageBytes}.");
        }

        if (producerLinger is { } linger && (linger < TimeSpan.Zero || linger > MaxProducerLinger || linger.Ticks % TimeSpan.TicksPerMillisecond != 0))
        {
            errors.Add("ProducerLinger must be between 0 and 1000 whole milliseconds.");
        }

        if (producerBatchSizeBytes is { } batchSize)
        {
            if (batchSize < MinProducerBatchSizeBytes)
            {
                errors.Add($"ProducerBatchSizeBytes must be at least {MinProducerBatchSizeBytes} bytes.");
            }
            else if (batchSize > maxMessageBytes)
            {
                errors.Add($"ProducerBatchSizeBytes ({batchSize}) cannot exceed MaxMessageBytes ({maxMessageBytes}).");
            }
        }

        if (!Enum.IsDefined(producerCompression))
        {
            errors.Add("ProducerCompression must be a valid KafkaCompression value.");
        }

        if (partitionQueueCapacity is < MinPartitionQueueCapacity or > MaxPartitionQueueCapacity)
        {
            errors.Add($"PartitionQueueCapacity must be between {MinPartitionQueueCapacity} and {MaxPartitionQueueCapacity}.");
        }

        if (defaultPartitionCount is < MinPartitionCount or > MaxPartitionCount)
        {
            errors.Add($"DefaultPartitionCount must be between {MinPartitionCount} and {MaxPartitionCount}.");
        }

        if (replicationFactor != -1 && replicationFactor < 1)
        {
            errors.Add("ReplicationFactor must be -1 (broker default) or between 1 and 32767.");
        }

        if (commitInterval < MinCommitInterval || commitInterval > MaxCommitInterval)
        {
            errors.Add("CommitInterval must be between 100 ms and 60 seconds.");
        }

        if (healthInterval <= TimeSpan.Zero)
        {
            errors.Add("HealthInterval must be greater than zero.");
        }

        foreach (var kvp in clientProperties)
        {
            if (string.IsNullOrWhiteSpace(kvp.Key))
            {
                errors.Add("ClientProperties cannot contain null or whitespace keys.");
                continue;
            }

            if (kvp.Value is null)
            {
                errors.Add($"ClientProperties value for '{kvp.Key}' cannot be null.");
                continue;
            }

            if (ForbiddenTuningPropertyToTyped.TryGetValue(kvp.Key, out var typedProp))
            {
                errors.Add($"ClientProperties key '{kvp.Key}' is prohibited by ASTER Kafka transport; use KafkaTransport.{typedProp} instead.");
                continue;
            }

            if (IsForbiddenClientProperty(kvp.Key))
            {
                errors.Add($"ClientProperties key '{kvp.Key}' is managed or prohibited by ASTER Kafka transport.");
                continue;
            }

            if (string.Equals(kvp.Key, "debug", StringComparison.OrdinalIgnoreCase))
            {
                debugEnabled = true;
            }
        }

        var (saslPassword, sslKeyPassword) = ValidateSecurityOptions(security, errors);

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }

        return (saslPassword, sslKeyPassword);
    }

    private static void ValidateBootstrapServers(string? servers, List<string> errors)
    {
        if (string.IsNullOrWhiteSpace(servers))
        {
            errors.Add("Kafka BootstrapServers is required.");
            return;
        }

        if (ContainsControlChar(servers)
            || servers.Contains('@', StringComparison.Ordinal)
            || servers.Contains("://", StringComparison.Ordinal)
            || servers.Contains('?', StringComparison.Ordinal)
            || servers.Contains('/', StringComparison.Ordinal)
            || servers.Contains('\\', StringComparison.Ordinal))
        {
            errors.Add("BootstrapServers must be a comma-separated list of 'host:port' endpoints without URI schemes or credentials.");
            return;
        }

        var entries = servers.Split(',');
        foreach (var rawEntry in entries)
        {
            var entry = rawEntry.Trim();
            if (entry.Length == 0 || entry.Any(char.IsWhiteSpace))
            {
                errors.Add("BootstrapServers contains an empty or malformed 'host:port' entry.");
                return;
            }

            var colon = entry.LastIndexOf(':');
            if (colon <= 0 || colon == entry.Length - 1)
            {
                errors.Add("Each BootstrapServers entry must specify 'host:port'.");
                return;
            }

            var hostPart = entry[..colon];
            var portPart = entry[(colon + 1)..];
            if (hostPart.StartsWith('[') && hostPart.EndsWith(']'))
            {
                if (hostPart.Length <= 2)
                {
                    errors.Add("BootstrapServers IPv6 host cannot be empty.");
                    return;
                }
            }
            else if (hostPart.Contains(':', StringComparison.Ordinal))
            {
                errors.Add("BootstrapServers IPv6 hosts must be enclosed in square brackets.");
                return;
            }

            if (!int.TryParse(portPart, NumberStyles.None, CultureInfo.InvariantCulture, out var port) || port is < 1 or > 65535)
            {
                errors.Add("BootstrapServers port must be an integer between 1 and 65535.");
                return;
            }
        }
    }

    private static (string? SaslPassword, string? SslKeyPassword) ValidateSecurityOptions(
        KafkaSecurityOptions security,
        List<string> errors)
    {
        if (!Enum.IsDefined(security.Protocol))
        {
            errors.Add("KafkaSecurityOptions.Protocol must be a valid KafkaSecurityProtocol value.");
            return (null, null);
        }

        var usesSasl = security.Protocol is KafkaSecurityProtocol.SaslPlaintext or KafkaSecurityProtocol.SaslSsl;
        var usesSsl = security.Protocol is KafkaSecurityProtocol.Ssl or KafkaSecurityProtocol.SaslSsl;

        string? saslPassword = null;
        string? sslKeyPassword = null;

        if (!usesSasl)
        {
            if (security.SaslMechanism.HasValue
                || !string.IsNullOrEmpty(security.SaslUsername)
                || security.SaslPasswordProvider is not null)
            {
                errors.Add("SASL mechanism, username, and password provider can only be set with SaslPlaintext or SaslSsl.");
            }
        }
        else
        {
            if (!security.SaslMechanism.HasValue || !Enum.IsDefined(security.SaslMechanism.Value))
            {
                errors.Add("SaslMechanism is required when using a SASL security protocol.");
            }

            if (string.IsNullOrWhiteSpace(security.SaslUsername) || ContainsControlChar(security.SaslUsername))
            {
                errors.Add("SaslUsername is required when using a SASL security protocol.");
            }

            if (security.Protocol == KafkaSecurityProtocol.SaslPlaintext
                && security.SaslMechanism == KafkaSaslMechanism.Plain
                && !security.AllowPlaintextCredentials)
            {
                errors.Add("SASL PLAIN over unencrypted SaslPlaintext requires AllowPlaintextCredentials = true.");
            }

            if (security.SaslPasswordProvider is null)
            {
                errors.Add("SaslPasswordProvider is required when using a SASL security protocol.");
            }
            else
            {
                try
                {
                    saslPassword = security.SaslPasswordProvider();
                    if (string.IsNullOrEmpty(saslPassword))
                    {
                        errors.Add("SaslPasswordProvider must return a non-empty password.");
                        saslPassword = null;
                    }
                }
                catch
                {
                    errors.Add("SaslPasswordProvider threw an exception while retrieving SASL credentials.");
                    saslPassword = null;
                }
            }
        }

        if (!usesSsl)
        {
            if (!string.IsNullOrEmpty(security.SslCaLocation)
                || !string.IsNullOrEmpty(security.SslCertificateLocation)
                || !string.IsNullOrEmpty(security.SslKeyLocation)
                || security.SslKeyPasswordProvider is not null)
            {
                errors.Add("TLS certificate and key options can only be set with Ssl or SaslSsl.");
            }
        }
        else
        {
            if (!string.IsNullOrEmpty(security.SslCertificateLocation) != !string.IsNullOrEmpty(security.SslKeyLocation))
            {
                errors.Add("SslCertificateLocation and SslKeyLocation must both be provided for mTLS.");
            }

            if (security.SslKeyPasswordProvider is not null)
            {
                if (string.IsNullOrEmpty(security.SslKeyLocation))
                {
                    errors.Add("SslKeyPasswordProvider requires SslKeyLocation.");
                }
                else
                {
                    try
                    {
                        sslKeyPassword = security.SslKeyPasswordProvider();
                        if (string.IsNullOrEmpty(sslKeyPassword))
                        {
                            errors.Add("SslKeyPasswordProvider must return a non-empty passphrase when configured.");
                            sslKeyPassword = null;
                        }
                    }
                    catch
                    {
                        errors.Add("SslKeyPasswordProvider threw an exception while retrieving the TLS key passphrase.");
                        sslKeyPassword = null;
                    }
                }
            }
        }

        return (saslPassword, sslKeyPassword);
    }

    public static void ValidateEndpointDefinition(EndpointDefinition endpoint, string? consumerGroupPrefix)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(endpoint.MessageTypes);

        if (endpoint.Durable == false)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Endpoint '{endpoint.Name}' specifies Durable=false, which is not supported by Kafka transport.");
        }

        if (endpoint.PrefetchCount.HasValue)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Endpoint '{endpoint.Name}' specifies PrefetchCount, which is not supported by Kafka transport (use ClientProperties 'queued.max.messages.kbytes').");
        }

        if (endpoint.Temporary)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Endpoint '{endpoint.Name}' is marked Temporary=true, which is not supported by Kafka transport.");
        }

        if (endpoint.RedeliveryIntervals.Count > 0)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Endpoint '{endpoint.Name}' configures delayed redelivery intervals, which is not supported by Kafka transport.");
        }

        if (endpoint.ConcurrentMessageLimit is < 1 or > 1024)
        {
            throw new ArgumentOutOfRangeException(nameof(endpoint), "ConcurrentMessageLimit must be between 1 and 1024 when specified.");
        }

        var errors = new List<string>();
        ValidateEndpointName(endpoint.Name, consumerGroupPrefix, errors);

        foreach (var contract in endpoint.MessageTypes)
        {
            if (string.IsNullOrEmpty(contract.Name) || contract.Version < 1)
            {
                errors.Add("Message contract name must be non-empty and version must be at least 1.");
                continue;
            }

            var contractTopic = FormatContractTopicName(contract.Name, contract.Version);
            if (!IsValidKafkaTopicName(contractTopic))
            {
                errors.Add($"Contract topic '{contractTopic}' violates Kafka topic naming rules ([a-z0-9._-], <= 249 chars).");
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }

    public static void ValidateEndpointName(string? endpointName, string? consumerGroupPrefix, List<string> errors)
    {
        if (string.IsNullOrEmpty(endpointName) || !IsValidKafkaTopicName(endpointName))
        {
            errors.Add($"Endpoint name '{endpointName}' is not a valid Kafka topic name ([a-z0-9._-], 1..{MaxTopicNameLength} chars).");
            return;
        }

        if (endpointName.StartsWith(ContractTopicPrefix, StringComparison.OrdinalIgnoreCase))
        {
            errors.Add($"Endpoint name '{endpointName}' cannot start with reserved prefix '{ContractTopicPrefix}'.");
        }

        if (endpointName.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            errors.Add($"Endpoint name '{endpointName}' cannot end with reserved suffix '{DeadLetterSuffix}'.");
        }

        var dlqTopic = FormatDeadLetterTopicName(endpointName);
        if (dlqTopic.Length > MaxTopicNameLength)
        {
            errors.Add($"Dead-letter topic name '{dlqTopic}' exceeds Kafka's {MaxTopicNameLength}-character limit.");
        }

        var groupId = FormatConsumerGroupId(consumerGroupPrefix, endpointName);
        if (Encoding.UTF8.GetByteCount(groupId) > MaxGroupIdLength)
        {
            errors.Add($"Consumer group id '{groupId}' exceeds {MaxGroupIdLength} bytes.");
        }
    }

    public static bool IsValidKafkaTopicName(string? topic)
    {
        if (string.IsNullOrEmpty(topic) || topic.Length > MaxTopicNameLength)
        {
            return false;
        }

        if (topic is "." or "..")
        {
            return false;
        }

        for (var i = 0; i < topic.Length; i++)
        {
            var c = topic[i];
            var allowed = (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c is '.' or '_' or '-';
            if (!allowed)
            {
                return false;
            }
        }

        return true;
    }

    public static string FormatContractTopicName(string messageType, int schemaVersion) =>
        $"aster.{messageType}.v{schemaVersion.ToString(CultureInfo.InvariantCulture)}";

    public static string FormatDeadLetterTopicName(string endpointName) =>
        string.Concat(endpointName, DeadLetterSuffix);

    public static string FormatConsumerGroupId(string? prefix, string endpointName) =>
        string.IsNullOrEmpty(prefix) ? endpointName : string.Concat(prefix, endpointName);

    public static string FormatDeadLetterAdminGroupId(string? prefix, string endpointName) =>
        string.Concat(prefix ?? string.Empty, "aster.dlq-admin.", endpointName);

    public static void ValidateOutgoingEnvelope(MessageEnvelope envelope, int maxMessageBytes, int maxPayloadBytes)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        if (envelope.Body.Length > maxPayloadBytes)
        {
            throw new ArgumentException(
                $"Message body size ({envelope.Body.Length} bytes) exceeds MaxPayloadBytes ({maxPayloadBytes}).",
                nameof(envelope));
        }

        if (envelope.SchemaVersion < 1)
        {
            throw new ArgumentException("SchemaVersion must be at least 1.", nameof(envelope));
        }

        ValidateRequiredString(envelope.MessageId, MaxMessageIdLength, nameof(MessageEnvelope.MessageId));
        ValidateRequiredString(envelope.MessageType, MaxMessageTypeLength, nameof(MessageEnvelope.MessageType));
        ValidateRequiredString(envelope.ContentType, MaxLongMetadataLength, nameof(MessageEnvelope.ContentType));
        ValidateOptionalString(envelope.CorrelationId, MaxShortMetadataLength, nameof(MessageEnvelope.CorrelationId));
        ValidateOptionalString(envelope.CausationId, MaxShortMetadataLength, nameof(MessageEnvelope.CausationId));
        ValidateOptionalString(envelope.TenantId, MaxShortMetadataLength, nameof(MessageEnvelope.TenantId));
        ValidateOptionalString(envelope.TraceParent, MaxLongMetadataLength, nameof(MessageEnvelope.TraceParent));
        ValidateOptionalString(envelope.PartitionKey, MaxLongMetadataLength, nameof(MessageEnvelope.PartitionKey));

        if (envelope.Headers is null)
        {
            throw new ArgumentException("Envelope Headers cannot be null.", nameof(envelope));
        }

        if (envelope.Headers.Count > MaxHeaderCount)
        {
            throw new ArgumentException($"Header count ({envelope.Headers.Count}) exceeds maximum allowed ({MaxHeaderCount}).", nameof(envelope));
        }

        long estimatedWireBytes = envelope.Body.Length
            + (envelope.PartitionKey is null ? 0 : Encoding.UTF8.GetByteCount(envelope.PartitionKey))
            + 512;

        foreach (var kvp in envelope.Headers)
        {
            if (string.IsNullOrEmpty(kvp.Key) || kvp.Key.Length > MaxHeaderKeyLength || ContainsControlChar(kvp.Key))
            {
                throw new ArgumentException($"Header key must be 1..{MaxHeaderKeyLength} characters without control characters.", nameof(envelope));
            }

            if (IsReservedEnvelopeHeader(kvp.Key))
            {
                throw new ArgumentException($"Header key '{kvp.Key}' is reserved and cannot be used.", nameof(envelope));
            }

            if (kvp.Value is null || kvp.Value.Length > MaxHeaderValueLength || ContainsControlChar(kvp.Value))
            {
                throw new ArgumentException($"Header value must be at most {MaxHeaderValueLength} characters without control characters.", nameof(envelope));
            }

            estimatedWireBytes += Encoding.UTF8.GetByteCount(kvp.Key) + Encoding.UTF8.GetByteCount(kvp.Value) + 8;
        }

        if (estimatedWireBytes > maxMessageBytes)
        {
            throw new ArgumentException(
                $"Estimated Kafka message size ({estimatedWireBytes} bytes) exceeds MaxMessageBytes ({maxMessageBytes}).",
                nameof(envelope));
        }
    }

    private static bool IsReservedEnvelopeHeader(string key) =>
        key.StartsWith(AsterReservedPrefix, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, TraceParentHeader, StringComparison.OrdinalIgnoreCase)
        || (string.Equals(key, TraceStateHeader, StringComparison.OrdinalIgnoreCase)
            && !string.Equals(key, TraceStateHeader, StringComparison.Ordinal));

    private static void ValidateRequiredString(string? value, int maxLength, string fieldName)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > maxLength || ContainsControlChar(value))
        {
            throw new ArgumentException($"{fieldName} must be 1..{maxLength} non-whitespace characters without control characters.", fieldName);
        }
    }

    private static void ValidateOptionalString(string? value, int maxLength, string fieldName)
    {
        if (value is not null && (value.Length > maxLength || ContainsControlChar(value)))
        {
            throw new ArgumentException($"{fieldName} must be at most {maxLength} characters without control characters.", fieldName);
        }
    }

    private static bool ContainsControlChar(string value)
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
