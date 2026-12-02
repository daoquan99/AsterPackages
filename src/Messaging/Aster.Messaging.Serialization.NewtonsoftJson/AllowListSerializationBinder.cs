using System.Collections.Frozen;
using System.Text;
using Newtonsoft.Json;
using Newtonsoft.Json.Serialization;

namespace Aster.Messaging.Serialization.NewtonsoftJson;

/// <summary>
/// An <see cref="ISerializationBinder"/> that restricts polymorphic type resolution (<c>$type</c>)
/// to an explicit allow-list of closed CLR types matched by normalized assembly name and full type name
/// (ignoring <c>Version</c>, <c>Culture</c>, and <c>PublicKeyToken</c> in both outer names and generic arguments).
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

            var normalizedAssembly = NormalizeAssemblyName(simpleAssemblyName);
            var normalizedType = NormalizeTypeName(type.FullName);
            map[(normalizedAssembly, normalizedType)] = type;
        }

        _allowedTypes = map.ToFrozenDictionary();
    }

    /// <inheritdoc />
    /// <exception cref="JsonSerializationException">
    /// <paramref name="assemblyName"/> or <paramref name="typeName"/> is missing, or does not match an allow-listed CLR type.
    /// </exception>
    public Type BindToType(string? assemblyName, string typeName)
    {
        if (string.IsNullOrWhiteSpace(assemblyName) || string.IsNullOrWhiteSpace(typeName))
        {
            throw new JsonSerializationException("Type resolution requires an allow-listed type name and assembly name.");
        }

        var normalizedAssembly = NormalizeAssemblyName(assemblyName);
        var normalizedType = NormalizeTypeName(typeName);
        if (string.IsNullOrEmpty(normalizedAssembly) || string.IsNullOrEmpty(normalizedType))
        {
            throw new JsonSerializationException("Type resolution requires an allow-listed type name and assembly name.");
        }

        if (_allowedTypes.TryGetValue((normalizedAssembly, normalizedType), out var resolved))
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

        var simpleAssemblyName = serializedType.Assembly.GetName().Name;
        assemblyName = string.IsNullOrEmpty(simpleAssemblyName)
            ? serializedType.Assembly.FullName
            : NormalizeAssemblyName(simpleAssemblyName);
        typeName = serializedType.FullName is null
            ? null
            : NormalizeTypeName(serializedType.FullName);
    }

    private static string NormalizeAssemblyName(string assemblyName)
    {
        var commaIndex = assemblyName.IndexOf(',');
        var span = commaIndex >= 0 ? assemblyName.AsSpan(0, commaIndex) : assemblyName.AsSpan();
        return span.Trim().ToString();
    }

    private static string NormalizeTypeName(string typeName)
    {
        var trimmed = typeName.Trim();
        if (!trimmed.Contains(',', StringComparison.Ordinal) && !trimmed.Contains('[', StringComparison.Ordinal))
        {
            return trimmed;
        }

        var sb = new StringBuilder(trimmed.Length);
        var stack = new Stack<BracketFrame>();
        var topCommaCount = 0;
        var topSkipping = false;

        for (var i = 0; i < trimmed.Length; i++)
        {
            var ch = trimmed[i];
            var inStack = stack.Count > 0;
            var current = inStack ? stack.Peek() : default;

            if (ch == '[')
            {
                if ((inStack && (current.Kind == BracketKind.Array || current.Skipping))
                    || (!inStack && topSkipping))
                {
                    if (inStack && current.Kind == BracketKind.Array)
                    {
                        sb.Append(ch);
                    }

                    continue;
                }

                var next = i + 1 < trimmed.Length ? trimmed[i + 1] : '\0';
                if (next is ']' or ',' or '*')
                {
                    stack.Push(new BracketFrame(BracketKind.Array));
                }
                else if (inStack && current.Kind == BracketKind.ArgList)
                {
                    stack.Push(new BracketFrame(BracketKind.TypeArg));
                }
                else
                {
                    stack.Push(new BracketFrame(BracketKind.ArgList));
                }

                sb.Append(ch);
            }
            else if (ch == ']')
            {
                if (inStack)
                {
                    stack.Pop();
                }

                if (inStack && current.Kind == BracketKind.Array)
                {
                    sb.Append(ch);
                    continue;
                }

                if (!inStack && topSkipping)
                {
                    continue;
                }

                sb.Append(ch);
            }
            else if (ch == ',')
            {
                if (inStack)
                {
                    if (current.Kind == BracketKind.Array)
                    {
                        sb.Append(ch);
                        continue;
                    }

                    if (current.Kind == BracketKind.ArgList)
                    {
                        sb.Append(ch);
                        while (i + 1 < trimmed.Length && trimmed[i + 1] == ' ')
                        {
                            i++;
                        }

                        continue;
                    }

                    var updated = stack.Pop();
                    updated.CommaCount++;
                    if (updated.CommaCount == 1)
                    {
                        sb.Append(", ");
                        while (i + 1 < trimmed.Length && trimmed[i + 1] == ' ')
                        {
                            i++;
                        }
                    }
                    else
                    {
                        updated.Skipping = true;
                    }

                    stack.Push(updated);
                }
                else
                {
                    topCommaCount++;
                    if (topCommaCount == 1)
                    {
                        sb.Append(", ");
                        while (i + 1 < trimmed.Length && trimmed[i + 1] == ' ')
                        {
                            i++;
                        }
                    }
                    else
                    {
                        topSkipping = true;
                    }
                }
            }
            else if (inStack ? !current.Skipping : !topSkipping)
            {
                sb.Append(ch);
            }
        }

        return sb.ToString();
    }

    private enum BracketKind
    {
        ArgList,
        TypeArg,
        Array,
    }

    private struct BracketFrame(BracketKind kind)
    {
        public BracketKind Kind = kind;
        public int CommaCount;
        public bool Skipping;
    }
}
