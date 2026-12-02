using System.Collections.Frozen;
using Newtonsoft.Json;
using Newtonsoft.Json.Serialization;

namespace Aster.Messaging.Serialization.NewtonsoftJson;

/// <summary>
/// An <see cref="ISerializationBinder"/> that restricts polymorphic type resolution (<c>$type</c>)
/// to an explicit allow-list of closed CLR types matched by full type name and assembly name.
/// </summary>
public sealed class AllowListSerializationBinder : ISerializationBinder
{
    private readonly FrozenDictionary<(string AssemblyName, string TypeName), Type> _allowedTypes;

    /// <summary>
    /// Initializes a new instance of the <see cref="AllowListSerializationBinder"/> class.
    /// </summary>
    /// <param name="allowedTypes">The closed CLR types permitted for polymorphic type resolution.</param>
    /// <exception cref="ArgumentNullException"><paramref name="allowedTypes"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="allowedTypes"/> contains a <see langword="null"/> entry or a type without a closed full name and assembly name.
    /// </exception>
    public AllowListSerializationBinder(IEnumerable<Type> allowedTypes)
    {
        ArgumentNullException.ThrowIfNull(allowedTypes);

        var map = new Dictionary<(string AssemblyName, string TypeName), Type>();
        foreach (var type in allowedTypes)
        {
            if (type is null)
            {
                throw new ArgumentException("Allowed types collection must not contain null entries.", nameof(allowedTypes));
            }

            if (type.ContainsGenericParameters || string.IsNullOrEmpty(type.FullName))
            {
                throw new ArgumentException(
                    "Allow-listed types must be closed CLR types with a non-empty full name.",
                    nameof(allowedTypes));
            }

            var simpleAssemblyName = type.Assembly.GetName().Name;
            if (string.IsNullOrEmpty(simpleAssemblyName))
            {
                throw new ArgumentException(
                    "Allow-listed types must belong to an assembly with a valid name.",
                    nameof(allowedTypes));
            }

            map[(simpleAssemblyName, type.FullName)] = type;

            if (!string.IsNullOrEmpty(type.Assembly.FullName))
            {
                map[(type.Assembly.FullName, type.FullName)] = type;
            }
        }

        _allowedTypes = map.ToFrozenDictionary();
    }

    /// <inheritdoc />
    /// <exception cref="JsonSerializationException">
    /// <paramref name="assemblyName"/> or <paramref name="typeName"/> is missing, or does not match an allow-listed CLR type.
    /// </exception>
    public Type BindToType(string? assemblyName, string typeName)
    {
        if (string.IsNullOrWhiteSpace(assemblyName) || typeName is null || string.IsNullOrWhiteSpace(typeName))
        {
            throw new JsonSerializationException("Type resolution requires an allow-listed type name and assembly name.");
        }

        if (_allowedTypes.TryGetValue((assemblyName, typeName), out var resolved))
        {
            return resolved;
        }

        throw new JsonSerializationException("Type is not permitted by the serialization binder allow-list.");
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="serializedType"/> is <see langword="null"/>.</exception>
    public void BindToName(Type serializedType, out string? assemblyName, out string? typeName)
    {
        ArgumentNullException.ThrowIfNull(serializedType);

        assemblyName = serializedType.Assembly.FullName;
        typeName = serializedType.FullName;
    }
}
