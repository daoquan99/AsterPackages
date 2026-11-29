using System.Linq.Expressions;

namespace Aster.Mapping;

/// <summary>
/// Configures how members are mapped from <typeparamref name="TSource"/> to <typeparamref name="TDestination"/>.
/// </summary>
/// <typeparam name="TSource">The source type.</typeparam>
/// <typeparam name="TDestination">The destination type.</typeparam>
public interface IMappingExpression<TSource, TDestination>
{
    /// <summary>
    /// Configures an explicit mapping rule for a direct member of <typeparamref name="TDestination"/>.
    /// </summary>
    /// <typeparam name="TMember">The type of the destination member.</typeparam>
    /// <param name="destinationMember">An expression selecting a direct member on <typeparamref name="TDestination"/>.</param>
    /// <param name="configure">An action that configures how the destination member is populated.</param>
    /// <returns>The same mapping expression for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="destinationMember"/> or <paramref name="configure"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="destinationMember"/> is not a direct property access on <typeparamref name="TDestination"/>.
    /// </exception>
    IMappingExpression<TSource, TDestination> ForMember<TMember>(
        Expression<Func<TDestination, TMember>> destinationMember,
        Action<IMemberConfiguration<TSource, TMember>> configure);

    /// <summary>
    /// Marks a direct member of <typeparamref name="TDestination"/> as intentionally unmapped.
    /// </summary>
    /// <typeparam name="TMember">The type of the destination member.</typeparam>
    /// <param name="destinationMember">An expression selecting a direct member on <typeparamref name="TDestination"/>.</param>
    /// <returns>The same mapping expression for fluent chaining.</returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="destinationMember"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="destinationMember"/> is not a direct property access on <typeparamref name="TDestination"/>.
    /// </exception>
    IMappingExpression<TSource, TDestination> Ignore<TMember>(
        Expression<Func<TDestination, TMember>> destinationMember);

    /// <summary>
    /// Registers a reverse mapping from <typeparamref name="TDestination"/> to <typeparamref name="TSource"/>.
    /// Reverse mapping is valid only when the forward map has no complex <c>MapFrom</c> expressions.
    /// Ignored members on the forward map are not inferred on the reverse map; the reverse map is validated independently.
    /// </summary>
    /// <returns>The mapping expression for the reverse mapping.</returns>
    IMappingExpression<TDestination, TSource> ReverseMap();
}
