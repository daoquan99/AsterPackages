using System.Linq.Expressions;

namespace Aster.Mapping;

/// <summary>
/// Configures the source value for a specific destination member.
/// </summary>
/// <typeparam name="TSource">The source type.</typeparam>
/// <typeparam name="TMember">The destination member type.</typeparam>
public interface IMemberConfiguration<TSource, TMember>
{
    /// <summary>
    /// Specifies the expression used to compute the value for the destination member from <typeparamref name="TSource"/>.
    /// </summary>
    /// <typeparam name="TSourceMember">The result type of the source expression.</typeparam>
    /// <param name="sourceMember">The expression evaluated against the source instance.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="sourceMember"/> is <see langword="null"/>.</exception>
    void MapFrom<TSourceMember>(Expression<Func<TSource, TSourceMember>> sourceMember);
}
