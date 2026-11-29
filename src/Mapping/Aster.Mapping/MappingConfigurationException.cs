using System.Diagnostics.CodeAnalysis;

namespace Aster.Mapping;

/// <summary>
/// Exception thrown when <see cref="MappingConfiguration.BuildMapper"/> detects one or more invalid mapping rules.
/// </summary>
[SuppressMessage("Design", "CA1032:Implement standard exception constructors", Justification = "Public API contract frozen by docs/specs/aster/tech-design.md §3.1.")]
public sealed class MappingConfigurationException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MappingConfigurationException"/> class with the collected validation errors.
    /// </summary>
    /// <param name="errors">The collection of configuration validation errors.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="errors"/> is <see langword="null"/>.</exception>
    public MappingConfigurationException(IReadOnlyList<string> errors)
        : base(FormatMessage(errors))
    {
        ArgumentNullException.ThrowIfNull(errors);
        Errors = Array.AsReadOnly(errors.ToArray());
    }

    /// <summary>
    /// Gets the list of configuration validation error messages.
    /// </summary>
    public IReadOnlyList<string> Errors { get; }

    private static string FormatMessage(IReadOnlyList<string> errors)
    {
        ArgumentNullException.ThrowIfNull(errors);
        if (errors.Count == 0)
        {
            return "Mapping configuration is invalid.";
        }

        return $"Mapping configuration is invalid ({errors.Count} error(s)):{Environment.NewLine}{string.Join(Environment.NewLine, errors)}";
    }
}
