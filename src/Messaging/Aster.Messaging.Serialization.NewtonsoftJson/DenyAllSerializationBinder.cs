using Newtonsoft.Json;
using Newtonsoft.Json.Serialization;

namespace Aster.Messaging.Serialization.NewtonsoftJson;

/// <summary>
/// Internal fail-closed <see cref="ISerializationBinder"/> assigned whenever a caller does not
/// supply a custom non-default binder, preventing attribute- or contract-resolver-driven <c>$type</c> resolution.
/// </summary>
internal sealed class DenyAllSerializationBinder : ISerializationBinder
{
    public static readonly DenyAllSerializationBinder Instance = new();

    private DenyAllSerializationBinder()
    {
    }

    public Type BindToType(string? assemblyName, string typeName) =>
        throw new JsonSerializationException(
            "Polymorphic $type resolution is disabled unless a custom non-default SerializationBinder is configured.");

    public void BindToName(Type serializedType, out string? assemblyName, out string? typeName)
    {
        ArgumentNullException.ThrowIfNull(serializedType);

        assemblyName = serializedType.Assembly.GetName().Name;
        typeName = serializedType.FullName;
    }
}
