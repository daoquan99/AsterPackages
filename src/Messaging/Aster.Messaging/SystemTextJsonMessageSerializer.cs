using System.Text.Json;

namespace Aster.Messaging;

/// <summary>
/// Default <see cref="IMessageSerializer"/> backed by <see cref="System.Text.Json"/> using <see cref="JsonSerializerDefaults.Web"/> (camelCase).
/// Never uses polymorphic wire type names; deserializes strictly to allow-listed CLR types.
/// </summary>
public sealed class SystemTextJsonMessageSerializer : IMessageSerializer
{
    private const string JsonContentType = "application/json";
    private const string DeserializationFailedMessage = "Message payload could not be deserialized.";

    private readonly JsonSerializerOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="SystemTextJsonMessageSerializer"/> class.
    /// </summary>
    /// <param name="options">
    /// Optional <see cref="JsonSerializerOptions"/> to copy and freeze. When <see langword="null"/>,
    /// <see cref="JsonSerializerDefaults.Web"/> is used.
    /// </param>
    public SystemTextJsonMessageSerializer(JsonSerializerOptions? options = null)
    {
        var copy = options is null
            ? new JsonSerializerOptions(JsonSerializerDefaults.Web)
            : new JsonSerializerOptions(options);
        copy.MakeReadOnly(populateMissingResolver: true);
        _options = copy;
    }

    /// <inheritdoc />
    public string ContentType => JsonContentType;

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="message"/> or <paramref name="messageType"/> is <see langword="null"/>.</exception>
    public ReadOnlyMemory<byte> Serialize(object message, Type messageType)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(messageType);

        return JsonSerializer.SerializeToUtf8Bytes(message, messageType, _options);
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="messageType"/> is <see langword="null"/>.</exception>
    /// <exception cref="MessageRejectedException">The JSON payload is malformed or deserializes to <see langword="null"/>.</exception>
    public object Deserialize(ReadOnlyMemory<byte> body, Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        object? result;
        try
        {
            result = JsonSerializer.Deserialize(body.Span, messageType, _options);
        }
        catch (JsonException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }
        catch (NotSupportedException)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }

        if (result is null)
        {
            throw new MessageRejectedException(DeserializationFailedMessage);
        }

        return result;
    }
}
