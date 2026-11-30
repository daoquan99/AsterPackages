using Microsoft.CodeAnalysis;

namespace Aster.Mediator.SourceGenerator;

#pragma warning disable RS2008 // Analyzer release tracking needs AdditionalFiles in the (frozen) csproj; IDs are documented in tech-design-p6-p9 §5.3.

/// <summary>Diagnostics ASTER1001–ASTER1004 (tech-design-p6-p9 §5.3).</summary>
internal static class MediatorDiagnostics
{
    private const string Category = "Aster.Mediator";

    public static readonly DiagnosticDescriptor DuplicateRequestHandler = new(
        id: "ASTER1001",
        title: "Multiple request handlers for the same request and response",
        messageFormat: "Request '{0}' (response '{1}') has more than one handler in this assembly: '{2}' and '{3}'",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Aster.Mediator dispatches each request/response pair to exactly one handler.");

    public static readonly DiagnosticDescriptor InaccessibleHandler = new(
        id: "ASTER1002",
        title: "Handler is not accessible from generated code; the assembly uses reflection scanning",
        messageFormat: "Handler '{0}' is not accessible from generated code (private, protected, file-local or with an inaccessible type argument); no registration module is generated and this assembly is scanned with reflection at startup",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Info,
        isEnabledByDefault: true,
        description: "Make the handler public or internal (and not nested in a private or protected type) to use compile-time registration.");

    public static readonly DiagnosticDescriptor OpenGenericHandler = new(
        id: "ASTER1003",
        title: "Open generic handler is ignored",
        messageFormat: "Open generic handler '{0}' is ignored; Aster.Mediator only registers closed handlers",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Open generic request and notification handlers are skipped by both reflection scanning and generated registration.");

    public static readonly DiagnosticDescriptor MediatorNotReferenced = new(
        id: "ASTER1004",
        title: "Aster.Mediator is not referenced",
        messageFormat: "The project references Aster.Mediator.SourceGenerator but not a compatible Aster.Mediator; no registration module is generated",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Add a package reference to Aster.Mediator or remove Aster.Mediator.SourceGenerator.");

    public static DiagnosticDescriptor? Find(string id) => id switch
    {
        "ASTER1001" => DuplicateRequestHandler,
        "ASTER1002" => InaccessibleHandler,
        "ASTER1003" => OpenGenericHandler,
        "ASTER1004" => MediatorNotReferenced,
        _ => null,
    };
}

#pragma warning restore RS2008
