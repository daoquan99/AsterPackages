namespace Aster.Mapping;

/// <summary>
/// Converts a value of type <typeparamref name="TSource"/> into a value of type <typeparamref name="TDestination"/>.
/// </summary>
/// <typeparam name="TSource">The source type.</typeparam>
/// <typeparam name="TDestination">The destination type.</typeparam>
public interface ITypeConverter<in TSource, out TDestination>
{
    /// <summary>
    /// Converts the specified <paramref name="source"/> value to <typeparamref name="TDestination"/>.
    /// </summary>
    /// <param name="source">The source value to convert.</param>
    /// <returns>The converted <typeparamref name="TDestination"/> value.</returns>
    TDestination Convert(TSource source);
}
