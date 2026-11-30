namespace Aster.Mapping;

/// <summary>
/// Marks a <c>static partial</c> class for compile-time mapping code generation by <c>Aster.Mapping.SourceGenerator</c>.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class GenerateMappingsAttribute : Attribute
{
    /// <summary>
    /// Gets or sets the maximum nesting depth applied when invoking generated partial mapping methods directly (1 to 1,024).
    /// Defaults to 64.
    /// </summary>
    public int MaxDepth { get; set; } = 64;
}

/// <summary>
/// Explicitly maps a direct source member name to a destination member name on a generated partial mapping method.
/// </summary>
[AttributeUsage(AttributeTargets.Method, AllowMultiple = true)]
public sealed class MapMemberAttribute : Attribute
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MapMemberAttribute"/> class.
    /// </summary>
    /// <param name="sourceMember">The direct source member name.</param>
    /// <param name="destinationMember">The destination member name.</param>
    /// <exception cref="ArgumentException"><paramref name="sourceMember"/> or <paramref name="destinationMember"/> is null or empty.</exception>
    public MapMemberAttribute(string sourceMember, string destinationMember)
    {
        ArgumentException.ThrowIfNullOrEmpty(sourceMember);
        ArgumentException.ThrowIfNullOrEmpty(destinationMember);
        SourceMember = sourceMember;
        DestinationMember = destinationMember;
    }

    /// <summary>
    /// Gets the direct source member name.
    /// </summary>
    public string SourceMember { get; }

    /// <summary>
    /// Gets the destination member name.
    /// </summary>
    public string DestinationMember { get; }
}

/// <summary>
/// Ignores a destination member when generating a partial mapping method.
/// </summary>
[AttributeUsage(AttributeTargets.Method, AllowMultiple = true)]
public sealed class IgnoreMemberAttribute : Attribute
{
    /// <summary>
    /// Initializes a new instance of the <see cref="IgnoreMemberAttribute"/> class.
    /// </summary>
    /// <param name="destinationMember">The destination member name to ignore.</param>
    /// <exception cref="ArgumentException"><paramref name="destinationMember"/> is null or empty.</exception>
    public IgnoreMemberAttribute(string destinationMember)
    {
        ArgumentException.ThrowIfNullOrEmpty(destinationMember);
        DestinationMember = destinationMember;
    }

    /// <summary>
    /// Gets the destination member name to ignore.
    /// </summary>
    public string DestinationMember { get; }
}

/// <summary>
/// Delegate signature invoked by the mapping runtime for compile-time generated create-new mappings.
/// </summary>
/// <typeparam name="TSource">The source type.</typeparam>
/// <typeparam name="TDestination">The destination type.</typeparam>
/// <param name="source">The source instance.</param>
/// <param name="depth">The current nesting depth.</param>
/// <param name="maxDepth">The configured maximum allowed nesting depth.</param>
/// <returns>The mapped destination instance.</returns>
public delegate TDestination GeneratedMapFunc<in TSource, out TDestination>(TSource source, int depth, int maxDepth);

/// <summary>
/// Delegate signature invoked by the mapping runtime for compile-time generated map-into-existing-destination mappings.
/// </summary>
/// <typeparam name="TSource">The source type.</typeparam>
/// <typeparam name="TDestination">The destination type.</typeparam>
/// <param name="source">The source instance.</param>
/// <param name="destination">The existing destination instance to populate.</param>
/// <param name="depth">The current nesting depth.</param>
/// <param name="maxDepth">The configured maximum allowed nesting depth.</param>
/// <returns>The populated destination instance.</returns>
public delegate TDestination GeneratedMapIntoFunc<in TSource, TDestination>(TSource source, TDestination destination, int depth, int maxDepth);
