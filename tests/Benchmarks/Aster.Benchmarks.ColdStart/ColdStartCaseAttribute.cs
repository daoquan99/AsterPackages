namespace Aster.Benchmarks.ColdStart;

/// <summary>
/// Marks a static cold-start benchmark case executed in an isolated child process per measurement (ADR-024 §5).
/// </summary>
/// <param name="id">The unique cold-start case identifier (e.g. <c>mediator.aster-generated</c>).</param>
[AttributeUsage(AttributeTargets.Method, AllowMultiple = false)]
public sealed class ColdStartCaseAttribute(string id) : Attribute
{
    /// <summary>
    /// Gets the unique case identifier.
    /// </summary>
    public string Id { get; } = id;
}
