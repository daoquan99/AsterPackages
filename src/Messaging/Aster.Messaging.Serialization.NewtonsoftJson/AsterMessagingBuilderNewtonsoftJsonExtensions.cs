using Newtonsoft.Json;

namespace Aster.Messaging.Serialization.NewtonsoftJson;

/// <summary>
/// Extension methods for configuring <see cref="NewtonsoftJsonMessageSerializer"/> on <see cref="AsterMessagingBuilder"/>.
/// </summary>
public static class AsterMessagingBuilderNewtonsoftJsonExtensions
{
    /// <summary>
    /// Configures ASTER Messaging to serialize and deserialize payloads using <see cref="NewtonsoftJsonMessageSerializer"/>.
    /// </summary>
    /// <param name="builder">The messaging builder to configure.</param>
    /// <param name="configure">Optional callback to configure <see cref="JsonSerializerSettings"/>.</param>
    /// <returns>The <paramref name="builder"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">
    /// <see cref="JsonSerializerSettings.TypeNameHandling"/> is enabled without a custom non-default <see cref="Newtonsoft.Json.Serialization.ISerializationBinder"/>.
    /// </exception>
    public static AsterMessagingBuilder UseNewtonsoftJson(
        this AsterMessagingBuilder builder,
        Action<JsonSerializerSettings>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        var settings = new JsonSerializerSettings();
        configure?.Invoke(settings);

        var serializer = new NewtonsoftJsonMessageSerializer(settings);
        return builder.UseSerializer(serializer);
    }
}
