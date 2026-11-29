namespace Aster.Mapping;

/// <summary>
/// Maps objects between configured source and destination types using precompiled delegates.
/// Implementations are immutable and thread-safe.
/// </summary>
public interface IMapper
{
    /// <summary>
    /// Maps <paramref name="source"/> to a new instance of <typeparamref name="TDestination"/>
    /// using the statically specified <typeparamref name="TSource"/> type.
    /// </summary>
    /// <typeparam name="TSource">The configured source type.</typeparam>
    /// <typeparam name="TDestination">The destination type.</typeparam>
    /// <param name="source">The source object to map.</param>
    /// <returns>The mapped <typeparamref name="TDestination"/> instance.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="source"/> is <see langword="null"/>.</exception>
    /// <exception cref="MappingException">Thrown when no mapping is configured or a runtime mapping rule fails.</exception>
    TDestination Map<TSource, TDestination>(TSource source);

    /// <summary>
    /// Maps <paramref name="source"/> to a new instance of <typeparamref name="TDestination"/>
    /// using the exact runtime type of <paramref name="source"/> (non-polymorphic).
    /// </summary>
    /// <typeparam name="TDestination">The destination type.</typeparam>
    /// <param name="source">The source object to map.</param>
    /// <returns>The mapped <typeparamref name="TDestination"/> instance.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="source"/> is <see langword="null"/>.</exception>
    /// <exception cref="MappingException">Thrown when no mapping is configured or a runtime mapping rule fails.</exception>
    TDestination Map<TDestination>(object source);

    /// <summary>
    /// Maps writable members from <paramref name="source"/> onto an existing <paramref name="destination"/> instance.
    /// Ignored members on <paramref name="destination"/> are preserved.
    /// </summary>
    /// <remarks>
    /// Mappings that target constructor-only or <c>init</c>-only members (unless explicitly marked with
    /// <see cref="IMappingExpression{TSource, TDestination}.Ignore{TMember}"/>) throw <see cref="MappingException"/>
    /// when invoked through this overload.
    /// </remarks>
    /// <typeparam name="TSource">The configured source type.</typeparam>
    /// <typeparam name="TDestination">The destination type.</typeparam>
    /// <param name="source">The source object to map from.</param>
    /// <param name="destination">The existing destination instance to populate.</param>
    /// <returns>The populated <paramref name="destination"/> instance.</returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="source"/> or <paramref name="destination"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="MappingException">
    /// Thrown when no mapping is configured, when the mapping has constructor-only or <c>init</c>-only members
    /// (unless ignored), or when a runtime mapping rule fails.
    /// </exception>
    TDestination Map<TSource, TDestination>(TSource source, TDestination destination);
}
