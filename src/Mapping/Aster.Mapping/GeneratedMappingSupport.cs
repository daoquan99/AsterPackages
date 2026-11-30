using System.ComponentModel;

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
    public static void CheckDepth(int depth, int maxDepth) =>
        throw new NotImplementedException("Planned: w1-mapping");

    /// <summary>
    /// Creates the standardized <see cref="MappingException"/> for a null-to-non-nullable member mapping error.
    /// </summary>
    /// <param name="sourceType">The formatted source type name.</param>
    /// <param name="destinationType">The formatted destination type name.</param>
    /// <param name="member">The destination member name.</param>
    /// <returns>A <see cref="MappingException"/> matching the runtime error format.</returns>
    public static MappingException NullToNonNullable(string sourceType, string destinationType, string member) =>
        throw new NotImplementedException("Planned: w1-mapping");

    /// <summary>
    /// Creates the standardized <see cref="MappingException"/> for an undefined enum value without exposing raw values.
    /// </summary>
    /// <param name="enumType">The formatted enum type name.</param>
    /// <returns>A <see cref="MappingException"/> matching the runtime error format.</returns>
    public static MappingException UndefinedEnumValue(string enumType) =>
        throw new NotImplementedException("Planned: w1-mapping");

    /// <summary>
    /// Creates the standardized <see cref="MappingException"/> for an invalid enum name without exposing raw input strings.
    /// </summary>
    /// <param name="enumType">The formatted enum type name.</param>
    /// <returns>A <see cref="MappingException"/> matching the runtime error format.</returns>
    public static MappingException InvalidEnumName(string enumType) =>
        throw new NotImplementedException("Planned: w1-mapping");

    /// <summary>
    /// Computes the deterministic structural shape fingerprint for the pair (<paramref name="source"/>, <paramref name="destination"/>)
    /// used to detect stale generated mappings during <see cref="MappingConfiguration.BuildMapper"/>.
    /// </summary>
    /// <param name="source">The source CLR type.</param>
    /// <param name="destination">The destination CLR type.</param>
    /// <returns>The structural fingerprint string.</returns>
    public static string ComputeFingerprint(Type source, Type destination) =>
        throw new NotImplementedException("Planned: w1-mapping");
}
