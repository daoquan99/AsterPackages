namespace Aster.Messaging;

internal static class EnvelopeValidation
{
    public const int MaxMessageIdLength = 128;
    public const int MaxMessageTypeLength = 256;
    public const int MaxShortMetadataLength = 128;
    public const int MaxLongMetadataLength = 256;
    public const int MaxHeaderCount = 64;
    public const int MaxHeaderKeyLength = 128;
    public const int MaxHeaderValueLength = 4096;

    private const string ReservedPrefix = "aster-";
    private const string TraceParentHeader = "traceparent";
    private const string TraceStateHeader = "tracestate";

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="key"/> is forbidden in caller-supplied <see cref="MessageOptions.Headers"/>.
    /// </summary>
    public static bool IsReservedUserHeader(string key) =>
        key.StartsWith(ReservedPrefix, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, TraceParentHeader, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, TraceStateHeader, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="key"/> is forbidden on a raw <see cref="MessageEnvelope.Headers"/> dictionary.
    /// Canonical lowercase <c>tracestate</c> (populated from <see cref="System.Diagnostics.Activity.TraceStateString"/>) is permitted.
    /// </summary>
    public static bool IsReservedEnvelopeHeader(string key) =>
        key.StartsWith(ReservedPrefix, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, TraceParentHeader, StringComparison.OrdinalIgnoreCase)
        || (string.Equals(key, TraceStateHeader, StringComparison.OrdinalIgnoreCase)
            && !string.Equals(key, TraceStateHeader, StringComparison.Ordinal));

    public static void ValidateOutgoing(MessageEnvelope envelope, int maxBodyBytes, int? transportMaxHeaders)
    {
        if (envelope.Body.Length > maxBodyBytes)
        {
            throw new ArgumentException($"Message body size ({envelope.Body.Length} bytes) exceeds MaxMessageBodyBytes ({maxBodyBytes}).", nameof(envelope));
        }

        if (envelope.SchemaVersion < 1)
        {
            throw new ArgumentException($"SchemaVersion must be greater than or equal to 1 (actual: {envelope.SchemaVersion}).", nameof(envelope));
        }

        ValidateRequiredString(envelope.MessageId, MaxMessageIdLength, nameof(MessageEnvelope.MessageId));
        ValidateRequiredString(envelope.MessageType, MaxMessageTypeLength, nameof(MessageEnvelope.MessageType));
        ValidateContentType(envelope.ContentType);
        ValidateOptionalString(envelope.CorrelationId, MaxShortMetadataLength, nameof(MessageEnvelope.CorrelationId));
        ValidateOptionalString(envelope.CausationId, MaxShortMetadataLength, nameof(MessageEnvelope.CausationId));
        ValidateOptionalString(envelope.TenantId, MaxShortMetadataLength, nameof(MessageEnvelope.TenantId));
        ValidateOptionalString(envelope.TraceParent, MaxLongMetadataLength, nameof(MessageEnvelope.TraceParent));
        ValidateOptionalString(envelope.PartitionKey, MaxLongMetadataLength, nameof(MessageEnvelope.PartitionKey));

        if (envelope.Headers is null)
        {
            throw new ArgumentException("Headers dictionary cannot be null.", nameof(envelope));
        }

        var effectiveMaxHeaders = transportMaxHeaders.HasValue
            ? Math.Min(MaxHeaderCount, transportMaxHeaders.Value)
            : MaxHeaderCount;

        if (envelope.Headers.Count > effectiveMaxHeaders)
        {
            throw new ArgumentException($"Header count ({envelope.Headers.Count}) exceeds maximum allowed ({effectiveMaxHeaders}).", nameof(envelope));
        }

        foreach (var kvp in envelope.Headers)
        {
            if (kvp.Key is null)
            {
                throw new ArgumentException("Header key cannot be null.", nameof(envelope));
            }

            if (kvp.Key.Length is 0 or > MaxHeaderKeyLength || ContainsControlChar(kvp.Key))
            {
                throw new ArgumentException($"Header key must be 1..{MaxHeaderKeyLength} characters without control characters.", nameof(envelope));
            }

            if (IsReservedEnvelopeHeader(kvp.Key))
            {
                throw new ArgumentException($"Header key '{kvp.Key}' is reserved and cannot be used.", nameof(envelope));
            }

            if (kvp.Value is null)
            {
                throw new ArgumentException("Header value cannot be null.", nameof(envelope));
            }

            if (kvp.Value.Length > MaxHeaderValueLength || ContainsControlChar(kvp.Value))
            {
                throw new ArgumentException($"Header value must be at most {MaxHeaderValueLength} characters without control characters.", nameof(envelope));
            }
        }
    }

    public static bool IsValidIncoming(MessageEnvelope? envelope, int maxBodyBytes)
    {
        if (envelope is null)
        {
            return false;
        }

        if (envelope.Body.Length > maxBodyBytes || envelope.SchemaVersion < 1)
        {
            return false;
        }

        if (!IsValidRequired(envelope.MessageId, MaxMessageIdLength)
            || !IsValidRequired(envelope.MessageType, MaxMessageTypeLength)
            || !IsValidRequired(envelope.ContentType, MaxLongMetadataLength)
            || !IsValidOptional(envelope.CorrelationId, MaxShortMetadataLength)
            || !IsValidOptional(envelope.CausationId, MaxShortMetadataLength)
            || !IsValidOptional(envelope.TenantId, MaxShortMetadataLength)
            || !IsValidOptional(envelope.TraceParent, MaxLongMetadataLength)
            || !IsValidOptional(envelope.PartitionKey, MaxLongMetadataLength))
        {
            return false;
        }

        if (envelope.Headers is null || envelope.Headers.Count > MaxHeaderCount)
        {
            return false;
        }

        foreach (var kvp in envelope.Headers)
        {
            if (!IsValidRequired(kvp.Key, MaxHeaderKeyLength)
                || kvp.Value is null
                || kvp.Value.Length > MaxHeaderValueLength
                || ContainsControlChar(kvp.Value))
            {
                return false;
            }
        }

        return true;
    }

    public static bool IsContentTypeMatch(string incomingContentType, string expectedContentType)
    {
        if (string.IsNullOrWhiteSpace(incomingContentType) || string.IsNullOrWhiteSpace(expectedContentType))
        {
            return false;
        }

        var expectedMediaType = ExtractMediaType(expectedContentType);
        var semiIndex = incomingContentType.IndexOf(';', StringComparison.Ordinal);
        if (semiIndex < 0)
        {
            return string.Equals(incomingContentType.Trim(), expectedMediaType, StringComparison.OrdinalIgnoreCase);
        }

        var incomingMediaType = incomingContentType.AsSpan(0, semiIndex).Trim();
        if (!incomingMediaType.Equals(expectedMediaType.AsSpan(), StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        // Validate optional parameters (e.g., charset=utf-8).
        var remainder = incomingContentType.AsSpan(semiIndex + 1);
        while (!remainder.IsEmpty)
        {
            var nextSemi = remainder.IndexOf(';');
            ReadOnlySpan<char> segment;
            if (nextSemi < 0)
            {
                segment = remainder.Trim();
                remainder = ReadOnlySpan<char>.Empty;
            }
            else
            {
                segment = remainder[..nextSemi].Trim();
                remainder = remainder[(nextSemi + 1)..];
            }

            if (segment.IsEmpty)
            {
                continue;
            }

            var eq = segment.IndexOf('=');
            if (eq <= 0 || eq == segment.Length - 1)
            {
                return false;
            }

            var paramName = segment[..eq].Trim();
            var rawValue = segment[(eq + 1)..].Trim();
            ReadOnlySpan<char> paramValue;
            if (rawValue.Length >= 2 && rawValue[0] == '"' && rawValue[^1] == '"')
            {
                paramValue = rawValue[1..^1];
                if (paramValue.Contains('"'))
                {
                    return false;
                }
            }
            else if (rawValue.Contains('"'))
            {
                return false;
            }
            else
            {
                paramValue = rawValue;
            }

            if (paramName.Equals("charset", StringComparison.OrdinalIgnoreCase))
            {
                if (!paramValue.Equals("utf-8", StringComparison.OrdinalIgnoreCase))
                {
                    return false;
                }
            }
            else
            {
                return false;
            }
        }

        return true;
    }

    private static string ExtractMediaType(string contentType)
    {
        var semi = contentType.IndexOf(';', StringComparison.Ordinal);
        return semi < 0 ? contentType.Trim() : contentType[..semi].Trim();
    }

    private static void ValidateRequiredString(string value, int maxLength, string fieldName)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > maxLength || ContainsControlChar(value))
        {
            throw new ArgumentException($"{fieldName} must be 1..{maxLength} non-whitespace characters without control characters.", fieldName);
        }
    }

    private static void ValidateContentType(string contentType)
    {
        ValidateRequiredString(contentType, MaxLongMetadataLength, nameof(MessageEnvelope.ContentType));

        var span = contentType.AsSpan();
        var semiIndex = span.IndexOf(';');
        var mediaType = (semiIndex < 0 ? span : span[..semiIndex]).Trim();

        var slashIndex = mediaType.IndexOf('/');
        if (slashIndex <= 0 || slashIndex == mediaType.Length - 1)
        {
            throw new ArgumentException("ContentType must be a valid MIME media type (type/subtype).", nameof(contentType));
        }

        var typePart = mediaType[..slashIndex];
        var subtypePart = mediaType[(slashIndex + 1)..];
        if (!IsValidMimeToken(typePart) || !IsValidMimeToken(subtypePart))
        {
            throw new ArgumentException("ContentType must be a valid MIME media type (type/subtype).", nameof(contentType));
        }

        if (semiIndex >= 0)
        {
            var remainder = span[(semiIndex + 1)..];
            while (!remainder.IsEmpty)
            {
                var nextSemi = remainder.IndexOf(';');
                ReadOnlySpan<char> segment;
                if (nextSemi < 0)
                {
                    segment = remainder.Trim();
                    remainder = ReadOnlySpan<char>.Empty;
                }
                else
                {
                    segment = remainder[..nextSemi].Trim();
                    remainder = remainder[(nextSemi + 1)..];
                }

                if (segment.IsEmpty)
                {
                    continue;
                }

                var eq = segment.IndexOf('=');
                if (eq <= 0 || eq == segment.Length - 1)
                {
                    throw new ArgumentException("ContentType contains a malformed parameter.", nameof(contentType));
                }

                var paramName = segment[..eq].Trim();
                var rawValue = segment[(eq + 1)..].Trim();
                if (!IsValidMimeToken(paramName))
                {
                    throw new ArgumentException("ContentType contains an invalid parameter name.", nameof(contentType));
                }

                if (rawValue.Length >= 2 && rawValue[0] == '"' && rawValue[^1] == '"')
                {
                    if (rawValue[1..^1].Contains('"'))
                    {
                        throw new ArgumentException("ContentType contains a malformed quoted parameter value.", nameof(contentType));
                    }
                }
                else if (!IsValidMimeToken(rawValue))
                {
                    throw new ArgumentException("ContentType contains an invalid parameter value.", nameof(contentType));
                }
            }
        }
    }

    private static bool IsValidMimeToken(ReadOnlySpan<char> token)
    {
        if (token.IsEmpty)
        {
            return false;
        }

        for (var i = 0; i < token.Length; i++)
        {
            var c = token[i];
            if (c <= 0x20 || c >= 0x7F || c is '(' or ')' or '<' or '>' or '@' or ',' or ';' or ':' or '\\' or '"' or '/' or '[' or ']' or '?' or '=')
            {
                return false;
            }
        }

        return true;
    }

    private static void ValidateOptionalString(string? value, int maxLength, string fieldName)
    {
        if (value is not null && (value.Length > maxLength || ContainsControlChar(value)))
        {
            throw new ArgumentException($"{fieldName} must be at most {maxLength} characters without control characters.", fieldName);
        }
    }

    private static bool IsValidRequired(string? value, int maxLength) =>
        !string.IsNullOrEmpty(value) && value.Length <= maxLength && !ContainsControlChar(value);

    private static bool IsValidOptional(string? value, int maxLength) =>
        value is null || (value.Length <= maxLength && !ContainsControlChar(value));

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
