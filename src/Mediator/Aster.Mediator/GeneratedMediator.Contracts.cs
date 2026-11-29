using System.ComponentModel;

namespace Aster.Mediator;

/// <summary>
/// Assembly-level attribute emitted by <c>Aster.Mediator.SourceGenerator</c> pointing to the generated registration module.
/// Intended for generated code only.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
[AttributeUsage(AttributeTargets.Assembly, AllowMultiple = false)]
public sealed class AsterGeneratedMediatorModuleAttribute : Attribute
{
    /// <summary>
    /// Initializes a new instance of the <see cref="AsterGeneratedMediatorModuleAttribute"/> class.
    /// </summary>
    /// <param name="moduleType">The generated type implementing <see cref="IAsterGeneratedMediatorModule"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="moduleType"/> is <see langword="null"/>.</exception>
    public AsterGeneratedMediatorModuleAttribute(Type moduleType)
    {
        ArgumentNullException.ThrowIfNull(moduleType);
        ModuleType = moduleType;
    }

    /// <summary>
    /// Gets the generated <see cref="IAsterGeneratedMediatorModule"/> type.
    /// </summary>
    public Type ModuleType { get; }
}

/// <summary>
/// Contract implemented by registration modules emitted by <c>Aster.Mediator.SourceGenerator</c>.
/// Intended for generated code only.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public interface IAsterGeneratedMediatorModule
{
    /// <summary>
    /// Gets the generated module contract version supported by this module (currently 1).
    /// </summary>
    int ContractVersion { get; }

    /// <summary>
    /// Registers discovered request and notification handlers with the provided registrar.
    /// </summary>
    /// <param name="registrar">The runtime registrar receiving generated handler registrations.</param>
    void Register(AsterGeneratedMediatorRegistrar registrar);
}
