using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using Newtonsoft.Json;
using Newtonsoft.Json.Serialization;

namespace Aster.Messaging.Serialization.NewtonsoftJson;

/// <summary>
/// Optional <see cref="IMessageSerializer"/> backed by <c>Newtonsoft.Json</c>.
/// Preserves default Newtonsoft conventions (PascalCase, <see cref="DefaultContractResolver"/>,
/// <see cref="JsonPropertyAttribute"/>, and <see cref="JsonConverter"/> instances) for legacy wire compatibility
/// while enforcing fail-closed <see cref="ISerializationBinder"/> (deny-all by default) and <c>MaxDepth</c> guards.
/// </summary>
public sealed class NewtonsoftJsonMessageSerializer : IMessageSerializer
{
    private const string JsonContentType = "application/json";
    private const string DeserializationFailedMessage = "Message payload could not be deserialized.";
    private const string BinderRequiredMessage =
        "TypeNameHandling other than TypeNameHandling.None requires a custom non-default SerializationBinder (such as AllowListSerializationBinder).";
    private const int DefaultMaxDepth = 64;

    private static ReadOnlySpan<byte> Utf8Bom => [0xEF, 0xBB, 0xBF];

    private static readonly UTF8Encoding Utf8NoBomEncoding =
        new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly JsonSerializer _serializer;

    /// <summary>
    /// Initializes a new instance of the <see cref="NewtonsoftJsonMessageSerializer"/> class.
    /// </summary>
    /// <param name="settings">
    /// Optional <see cref="JsonSerializerSettings"/> to shallow-snapshot into an isolated <see cref="JsonSerializer"/>.
    /// When <see langword="null"/>, default Newtonsoft settings are used with <c>MaxDepth</c> set to <c>64</c>
    /// and a deny-all <see cref="ISerializationBinder"/>.
    /// </param>
    /// <exception cref="ArgumentException">
    /// <see cref="JsonSerializerSettings.TypeNameHandling"/> is not <see cref="TypeNameHandling.None"/>
    /// without a custom non-default <see cref="ISerializationBinder"/>.
    /// </exception>
    public NewtonsoftJsonMessageSerializer(JsonSerializerSettings? settings = null)
    {
        if (settings is not null
            && settings.TypeNameHandling != TypeNameHandling.None
            && !IsCustomBinder(settings.SerializationBinder))
        {
            throw new ArgumentException(BinderRequiredMessage, nameof(settings));
        }

        var serializer = JsonSerializer.Create(settings);

        if (serializer.TypeNameHandling != TypeNameHandling.None
            && !IsCustomBinder(serializer.SerializationBinder))
        {
            throw new ArgumentException(BinderRequiredMessage, nameof(settings));
        }

        // Prevent [JsonProperty(TypeNameHandling=...)], [JsonObject(ItemTypeNameHandling=...)], or custom
        // IContractResolver rules from invoking DefaultSerializationBinder.BindToType when settings.TypeNameHandling is None.
        if (!IsCustomBinder(serializer.SerializationBinder))
        {
            serializer.SerializationBinder = DenyAllSerializationBinder.Instance;
        }

        serializer.MaxDepth ??= DefaultMaxDepth;
        _serializer = serializer;
    }

    /// <inheritdoc />
    public string ContentType => JsonContentType;

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="message"/> or <paramref name="messageType"/> is <see langword="null"/>.</exception>
    public ReadOnlyMemory<byte> Serialize(object message, Type messageType)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(messageType);

        using var stream = new MemoryStream();
        using (var streamWriter = new StreamWriter(stream, Utf8NoBomEncoding, bufferSize: 1024, leaveOpen: true))
        using (var jsonWriter = new JsonTextWriter(streamWriter))
        {
            jsonWriter.CloseOutput = false;
            jsonWriter.Formatting = _serializer.Formatting;
            _serializer.Serialize(jsonWriter, message, messageType);
            jsonWriter.Flush();
        }

        if (stream.TryGetBuffer(out var segment) && segment.Array is not null)
        {
            return new ReadOnlyMemory<byte>(segment.Array, segment.Offset, segment.Count);
        }

        return stream.ToArray();
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="messageType"/> is <see langword="null"/>.</exception>
    /// <exception cref="MessageRejectedException">
    /// The JSON payload is empty, invalid UTF-8, malformed, exceeds <c>MaxDepth</c>, contains trailing content,
    /// deserializes to <see langword="null"/>, triggers disallowed <c>$type</c> resolution,
    /// or produces a value not assignable to <paramref name="messageType"/>.
    /// </exception>
    public object Deserialize(ReadOnlyMemory<byte> body, Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        if (body.IsEmpty)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }

        byte[] buffer;
        int offset;
        int count;
        if (MemoryMarshal.TryGetArray(body, out var segment) && segment.Array is { } array)
        {
            buffer = array;
            offset = segment.Offset;
            count = segment.Count;
        }
        else
        {
            buffer = body.ToArray();
            offset = 0;
            count = buffer.Length;
        }

        // Strip only an explicit UTF-8 BOM and keep BOM detection disabled so UTF-16/UTF-32 BOMs are rejected by strict UTF-8 decoding.
        if (count >= 3 && buffer.AsSpan(offset, 3).SequenceEqual(Utf8Bom))
        {
            offset += 3;
            count -= 3;
        }

        if (count == 0)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }

        object? result;
        try
        {
            using var stream = new MemoryStream(buffer, offset, count, writable: false);
            using var streamReader = new StreamReader(stream, Utf8NoBomEncoding, detectEncodingFromByteOrderMarks: false);
            using var jsonReader = new JsonTextReader(streamReader);
            jsonReader.CloseInput = false;
            jsonReader.MaxDepth = _serializer.MaxDepth ?? DefaultMaxDepth;

            result = _serializer.Deserialize(jsonReader, messageType);

            // Newtonsoft's CheckAdditionalContent defaults to false, which would silently ignore trailing tokens
            // or concatenated JSON objects. Always drain the reader to match SystemTextJsonMessageSerializer.
            while (jsonReader.Read())
            {
                if (jsonReader.TokenType != JsonToken.Comment)
                {
                    throw new MessageRejectedException(DeserializationFailedMessage);
                }
            }
        }
        catch (JsonException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (NotSupportedException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (InvalidCastException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (FormatException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (OverflowException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (DecoderFallbackException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (ArgumentException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (InvalidOperationException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }

        if (result is null || !messageType.IsInstanceOfType(result))
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }

        return result;
    }

    private static bool IsCustomBinder(ISerializationBinder? binder)
    {
        if (binder is null || binder is DefaultSerializationBinder)
        {
            return false;
        }

        var binderType = binder.GetType();
        if (binderType == typeof(DenyAllSerializationBinder))
        {
            return false;
        }

        // JsonSerializerSettings.Binder wraps System.Runtime.Serialization.SerializationBinder in Newtonsoft's
        // internal SerializationBinderAdapter; inspect the wrapped instance and fail closed if unknown.
        if (string.Equals(
                binderType.FullName,
                "Newtonsoft.Json.Serialization.SerializationBinderAdapter",
                StringComparison.Ordinal))
        {
            var innerField = binderType.GetField(
                "SerializationBinder",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
            var inner = innerField?.GetValue(binder);
            return inner is not null && inner is not DefaultSerializationBinder;
        }

        return true;
    }
}
