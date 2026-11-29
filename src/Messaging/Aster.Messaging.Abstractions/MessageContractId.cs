namespace Aster.Messaging;

/// <summary>
/// Uniquely identifies a versioned message contract by its logical name and schema version.
/// </summary>
/// <param name="Name">The logical contract name (for example, <c>orders.created</c>).</param>
/// <param name="Version">The schema version number (1 or greater).</param>
public readonly record struct MessageContractId(string Name, int Version)
{
    /// <summary>
    /// Returns the canonical string representation in the form <c>{Name}/v{Version}</c>.
    /// </summary>
    /// <returns>The formatted contract identifier.</returns>
    public override string ToString() => $"{Name}/v{Version}";
}
