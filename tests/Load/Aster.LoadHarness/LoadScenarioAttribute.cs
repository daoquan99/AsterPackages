namespace Aster.LoadHarness;

/// <summary>
/// Marks a load harness scenario discovered by <c>Aster.LoadHarness</c> CLI (tech-design-p10 §3.2).
/// </summary>
/// <param name="id">The fixed scenario identifier (for example <c>rabbitmq.publish</c>).</param>
[AttributeUsage(AttributeTargets.Class, AllowMultiple = false)]
public sealed class LoadScenarioAttribute(string id) : Attribute
{
    /// <summary>
    /// Gets the fixed scenario identifier.
    /// </summary>
    public string Id { get; } = id;
}
