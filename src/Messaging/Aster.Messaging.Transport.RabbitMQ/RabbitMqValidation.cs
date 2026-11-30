using System.Globalization;
using System.Security.Authentication;
using System.Text;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ;

internal static class RabbitMqValidation
{
    public const int MaxAmqpShortStringBytes = 255;
    public const string DeadLetterSuffix = ".dead-letter";
    public const string AmqReservedPrefix = "amq.";
    public const string AsterReservedPrefix = "aster-";
    public const string TraceParentHeader = "traceparent";

    public static Uri ValidateAndParseUri(string? uriString)
    {
        if (string.IsNullOrWhiteSpace(uriString))
        {
            throw new MessagingConfigurationException(["RabbitMQ connection string is required."]);
        }

        if (!Uri.TryCreate(uriString, UriKind.Absolute, out var uri))
        {
            throw new MessagingConfigurationException(["RabbitMQ connection string is not a valid absolute URI."]);
        }

        if (!string.Equals(uri.Scheme, "amqp", StringComparison.OrdinalIgnoreCase)
            && !string.Equals(uri.Scheme, "amqps", StringComparison.OrdinalIgnoreCase))
        {
            throw new MessagingConfigurationException(["RabbitMQ connection string must use the 'amqp' or 'amqps' scheme."]);
        }

        if (string.IsNullOrWhiteSpace(uri.Host))
        {
            throw new MessagingConfigurationException(["RabbitMQ connection string must specify a host."]);
        }

        try
        {
            // Validate URI compatibility with RabbitMQ.Client without ever exposing the URI or inner exception.
            _ = new ConnectionFactory { Uri = uri };
        }
        catch
        {
            throw new MessagingConfigurationException(["RabbitMQ connection string is invalid."]);
        }

        return uri;
    }

    public static void ValidateTlsConfiguration(Uri validatedUri, RabbitMqTlsOptions? tlsOptions)
    {
        if (tlsOptions is null)
        {
            return;
        }

        if (!string.Equals(validatedUri.Scheme, "amqps", StringComparison.OrdinalIgnoreCase))
        {
            throw new MessagingConfigurationException(
                ["ConfigureTls requires an 'amqps://' connection URI and cannot be used with plain 'amqp://'."]);
        }

        var protocols = tlsOptions.SslProtocols;
        if (protocols != SslProtocols.None && (protocols & ~(SslProtocols.Tls12 | SslProtocols.Tls13)) != 0)
        {
            throw new MessagingConfigurationException(
                ["Configured SslProtocols must not include protocol versions below TLS 1.2."]);
        }
    }

    public static string FormatContractExchangeName(string messageType, int schemaVersion) =>
        $"aster.{messageType}.v{schemaVersion.ToString(CultureInfo.InvariantCulture)}";

    public static void ValidateEndpointDefinition(EndpointDefinition endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentException.ThrowIfNullOrEmpty(endpoint.Name);
        ArgumentNullException.ThrowIfNull(endpoint.MessageTypes);

        if (endpoint.Durable == false && !endpoint.Temporary)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Endpoint '{endpoint.Name}' specifies Durable=false, which is not supported by RabbitMQ transport (quorum queues are always durable).");
        }

        if (endpoint.Durable == true && endpoint.Temporary)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Endpoint '{endpoint.Name}' specifies Durable=true with Temporary=true, which is not supported (temporary reply endpoints are non-durable).");
        }

        if (endpoint.PrefetchCount is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(endpoint), "PrefetchCount must be between 1 and 65535 when specified.");
        }

        if (endpoint.ConcurrentMessageLimit is < 1 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(endpoint), "ConcurrentMessageLimit must be between 1 and 65535 when specified.");
        }

        ValidateQueueName(endpoint.Name, nameof(endpoint));

        foreach (var contract in endpoint.MessageTypes)
        {
            if (string.IsNullOrEmpty(contract.Name))
            {
                throw new ArgumentException("Message contract name cannot be empty.", nameof(endpoint));
            }

            if (contract.Version < 1)
            {
                throw new ArgumentException("Message contract version must be at least 1.", nameof(endpoint));
            }

            var exchangeName = FormatContractExchangeName(contract.Name, contract.Version);
            ValidateExchangeName(exchangeName, nameof(endpoint));
        }
    }

    public static void ValidateQueueName(string queueName, string paramName)
    {
        ArgumentException.ThrowIfNullOrEmpty(queueName, paramName);

        if (queueName.StartsWith(AmqReservedPrefix, StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("Queue name cannot start with the reserved AMQP prefix 'amq.'.", paramName);
        }

        var byteCount = Encoding.UTF8.GetByteCount(queueName);
        if (byteCount > MaxAmqpShortStringBytes)
        {
            throw new ArgumentException($"Queue name exceeds the AMQP 255-byte UTF-8 limit ({byteCount} bytes).", paramName);
        }

        var dlqByteCount = byteCount + DeadLetterSuffix.Length;
        if (dlqByteCount > MaxAmqpShortStringBytes)
        {
            throw new ArgumentException(
                $"Dead-letter queue name ('<endpoint>{DeadLetterSuffix}') exceeds the AMQP 255-byte UTF-8 limit ({dlqByteCount} bytes).",
                paramName);
        }
    }

    public static void ValidateExchangeName(string exchangeName, string paramName)
    {
        ArgumentException.ThrowIfNullOrEmpty(exchangeName, paramName);

        if (exchangeName.StartsWith(AmqReservedPrefix, StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("Exchange name cannot start with the reserved AMQP prefix 'amq.'.", paramName);
        }

        var byteCount = Encoding.UTF8.GetByteCount(exchangeName);
        if (byteCount > MaxAmqpShortStringBytes)
        {
            throw new ArgumentException($"Exchange name exceeds the AMQP 255-byte UTF-8 limit ({byteCount} bytes).", paramName);
        }
    }

    public static void ValidateRoutingKey(string routingKey, string paramName)
    {
        ArgumentException.ThrowIfNullOrEmpty(routingKey, paramName);

        if (routingKey.StartsWith(AmqReservedPrefix, StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("Destination routing key cannot start with the reserved AMQP prefix 'amq.'.", paramName);
        }

        var byteCount = Encoding.UTF8.GetByteCount(routingKey);
        if (byteCount > MaxAmqpShortStringBytes)
        {
            throw new ArgumentException($"Destination routing key exceeds the AMQP 255-byte UTF-8 limit ({byteCount} bytes).", paramName);
        }
    }

    public static void ValidateOutgoingEnvelope(MessageEnvelope envelope, int maxMessageSizeBytes, bool validateExchangeName)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        if (envelope.Body.Length > maxMessageSizeBytes)
        {
            throw new ArgumentException(
                $"Message body size ({envelope.Body.Length} bytes) exceeds MaxMessageSizeBytes ({maxMessageSizeBytes}).",
                nameof(envelope));
        }

        if (envelope.SchemaVersion < 1)
        {
            throw new ArgumentException("SchemaVersion must be at least 1.", nameof(envelope));
        }

        ValidateRequiredShortString(envelope.MessageId, nameof(envelope), nameof(MessageEnvelope.MessageId));
        ValidateRequiredShortString(envelope.MessageType, nameof(envelope), nameof(MessageEnvelope.MessageType));
        ValidateRequiredShortString(envelope.ContentType, nameof(envelope), nameof(MessageEnvelope.ContentType));
        ValidateOptionalShortString(envelope.CorrelationId, nameof(envelope), nameof(MessageEnvelope.CorrelationId));

        if (validateExchangeName)
        {
            var exchangeName = FormatContractExchangeName(envelope.MessageType, envelope.SchemaVersion);
            ValidateExchangeName(exchangeName, nameof(envelope));
        }

        if (envelope.Headers is null)
        {
            throw new ArgumentException("Envelope Headers cannot be null.", nameof(envelope));
        }

        foreach (var kvp in envelope.Headers)
        {
            if (string.IsNullOrEmpty(kvp.Key))
            {
                throw new ArgumentException("Header key cannot be null or empty.", nameof(envelope));
            }

            if (kvp.Value is null)
            {
                throw new ArgumentException("Header value cannot be null.", nameof(envelope));
            }

            if (ContainsControlChar(kvp.Key) || ContainsControlChar(kvp.Value))
            {
                throw new ArgumentException("Header keys and values cannot contain control characters.", nameof(envelope));
            }

            if ((kvp.Key.StartsWith(AsterReservedPrefix, StringComparison.OrdinalIgnoreCase)
                    && !(!validateExchangeName && kvp.Key is AsterHeaders.ReplyTo or AsterHeaders.InReplyTo))
                || string.Equals(kvp.Key, TraceParentHeader, StringComparison.OrdinalIgnoreCase))
            {
                throw new ArgumentException($"Header key '{kvp.Key}' uses a reserved prefix or name.", nameof(envelope));
            }

            var wireKey = RabbitMqEnvelopeMapper.FormatOutgoingHeaderKey(kvp.Key);
            var wireKeyBytes = Encoding.UTF8.GetByteCount(wireKey);
            if (wireKeyBytes > MaxAmqpShortStringBytes)
            {
                throw new ArgumentException(
                    $"Header key exceeds the AMQP 255-byte UTF-8 shortstr limit ({wireKeyBytes} bytes on wire).",
                    nameof(envelope));
            }
        }
    }

    private static void ValidateRequiredShortString(string? value, string paramName, string fieldName)
    {
        if (string.IsNullOrEmpty(value))
        {
            throw new ArgumentException($"{fieldName} cannot be null or empty.", paramName);
        }

        var byteCount = Encoding.UTF8.GetByteCount(value);
        if (byteCount > MaxAmqpShortStringBytes)
        {
            throw new ArgumentException($"{fieldName} exceeds the AMQP 255-byte UTF-8 limit ({byteCount} bytes).", paramName);
        }
    }

    private static void ValidateOptionalShortString(string? value, string paramName, string fieldName)
    {
        if (value is null)
        {
            return;
        }

        var byteCount = Encoding.UTF8.GetByteCount(value);
        if (byteCount > MaxAmqpShortStringBytes)
        {
            throw new ArgumentException($"{fieldName} exceeds the AMQP 255-byte UTF-8 limit ({byteCount} bytes).", paramName);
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
