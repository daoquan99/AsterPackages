using System.ComponentModel;
using System.Runtime.CompilerServices;
using Aster.Mapping.Internal;

namespace Aster.Mapping;

/// <summary>
/// Runtime helper routines invoked by code emitted by <c>Aster.Mapping.SourceGenerator</c>.
/// Intended for generated code only.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class GeneratedMappingSupport
{
    /// <summary>
    /// Verifies that the current nesting depth does not exceed <paramref name="maxDepth"/> and that sufficient execution stack remains.
    /// </summary>
    /// <param name="depth">The current mapping nesting depth.</param>
    /// <param name="maxDepth">The maximum allowed nesting depth.</param>
    /// <remarks>
    /// This overload has no type names, so its messages omit the "while mapping from ... to ..." suffix that the runtime
    /// compiler uses. Generated mapping code therefore emits its own depth check with the exact runtime message and only
    /// relies on this helper for hand-written callers.
    /// </remarks>
    /// <exception cref="MappingException">The depth limit is exceeded or the execution stack is insufficient.</exception>
    public static void CheckDepth(int depth, int maxDepth)
    {
        if (depth > maxDepth)
        {
            throw new MappingException($"Maximum mapping depth ({maxDepth}) exceeded.");
        }

        if (!RuntimeHelpers.TryEnsureSufficientExecutionStack())
        {
            throw new MappingException("Insufficient execution stack while mapping.");
        }
    }

    /// <summary>
    /// Creates the standardized <see cref="MappingException"/> for a null-to-non-nullable member mapping error.
    /// </summary>
    /// <param name="sourceType">The formatted source type name.</param>
    /// <param name="destinationType">The formatted destination type name.</param>
    /// <param name="member">The destination member name.</param>
    /// <returns>A <see cref="MappingException"/> matching the runtime error format.</returns>
    /// <remarks>The message only names <paramref name="destinationType"/>, exactly like the runtime compiler.</remarks>
    public static MappingException NullToNonNullable(string sourceType, string destinationType, string member)
    {
        ArgumentNullException.ThrowIfNull(destinationType);
        return new MappingException($"Cannot map null value to non-nullable type '{destinationType}'.");
    }

    /// <summary>
    /// Creates the standardized <see cref="MappingException"/> for an undefined enum value without exposing raw values.
    /// </summary>
    /// <param name="enumType">The formatted enum type name.</param>
    /// <returns>A <see cref="MappingException"/> matching the runtime error format.</returns>
    public static MappingException UndefinedEnumValue(string enumType)
    {
        ArgumentNullException.ThrowIfNull(enumType);
        return new MappingException($"Undefined enum value for source enum '{enumType}'.");
    }

    /// <summary>
    /// Creates the standardized <see cref="MappingException"/> for an invalid enum name without exposing raw input strings.
    /// </summary>
    /// <param name="enumType">The formatted enum type name.</param>
    /// <returns>A <see cref="MappingException"/> matching the runtime error format.</returns>
    public static MappingException InvalidEnumName(string enumType)
    {
        ArgumentNullException.ThrowIfNull(enumType);
        return new MappingException($"Cannot map string value to enum '{enumType}'.");
    }

    /// <summary>
    /// Computes the deterministic structural shape fingerprint for the pair (<paramref name="source"/>, <paramref name="destination"/>)
    /// used to detect stale generated mappings during <see cref="MappingConfiguration.BuildMapper"/>.
    /// </summary>
    /// <param name="source">The source CLR type.</param>
    /// <param name="destination">The destination CLR type.</param>
    /// <returns>The structural fingerprint string.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="source"/> or <paramref name="destination"/> is <see langword="null"/>.</exception>
    public static string ComputeFingerprint(Type source, Type destination)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(destination);
        return MappingFingerprint.Compute(source, destination);
    }
}
