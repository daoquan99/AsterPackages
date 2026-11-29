namespace Aster.Messaging;

/// <summary>
/// Declares the logical message contract name and schema version for a CLR message type.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class AsterMessageAttribute : Attribute
{
    /// <summary>
    /// Initializes a new instance of the <see cref="AsterMessageAttribute"/> class.
    /// </summary>
    /// <param name="name">
    /// The logical message name. Must be 1 to 256 characters matching <c>^[a-z0-9]+([.-][a-z0-9]+)*$</c>.
    /// </param>
    /// <param name="version">The schema version number. Must be 1 or greater.</param>
    /// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">
    /// <paramref name="name"/> is invalid or <paramref name="version"/> is less than 1.
    /// </exception>
    public AsterMessageAttribute(string name, int version = 1)
    {
        ArgumentNullException.ThrowIfNull(name);
        if (!NameValidation.IsValidContractOrEndpointName(name, allowUnderscore: false))
        {
            throw new ArgumentException(
                "Message name must be 1 to 256 characters matching '^[a-z0-9]+([.-][a-z0-9]+)*$'.",
                nameof(name));
        }

        if (version < 1)
        {
            throw new ArgumentException("Message schema version must be greater than or equal to 1.", nameof(version));
        }

        Name = name;
        Version = version;
    }

    /// <summary>
    /// Gets the logical message contract name.
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// Gets the message schema version.
    /// </summary>
    public int Version { get; }
}
