using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator;

/// <summary>ASTER2xxx diagnostics (tech-design-p6-p9 §5.4).</summary>
internal static class MappingDiagnostics
{
    private const string Category = "Aster.Mapping";

    public static readonly DiagnosticDescriptor UnmappedMember = new(
        "ASTER2001", "Destination member is not mapped", "{0}: destination member '{1}' is not mapped", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor NoConversion = new(
        "ASTER2002", "No conversion rule between member types", "{0}: no conversion rule for member '{1}' from '{2}' to '{3}'", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor MissingNestedMap = new(
        "ASTER2003", "Complex member has no partial mapping method", "{0}: member '{1}' needs a partial mapping method '{3} M({2})' in the same class", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor UnknownMember = new(
        "ASTER2004", "Unknown or unusable member in MapMember/IgnoreMember", "{0}: {1}", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor AmbiguousMember = new(
        "ASTER2005", "Ambiguous member name match", "{0}: {1} '{2}' is ambiguous; multiple source members match case-insensitively ({3})", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor ConstructorProblem = new(
        "ASTER2006", "Cannot construct destination", "{0}: {1}", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor EnumProblem = new(
        "ASTER2007", "Enum mapping not supported", "{0}: {1}", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor InvalidDeclaration = new(
        "ASTER2008", "Invalid generated mapping declaration", "{0}", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor DuplicateMethod = new(
        "ASTER2009", "Duplicate partial mapping method", "{0}: another partial method already maps '{1}' to '{2}' ({3})", Category, DiagnosticSeverity.Error, true);

    public static readonly DiagnosticDescriptor MaxDepthOutOfRange = new(
        "ASTER2010", "MaxDepth out of range", "GenerateMappings.MaxDepth {0} is outside 1..1024; 64 is used", Category, DiagnosticSeverity.Warning, true);

    public static DiagnosticDescriptor Get(string id) => id switch
    {
        "ASTER2001" => UnmappedMember,
        "ASTER2002" => NoConversion,
        "ASTER2003" => MissingNestedMap,
        "ASTER2004" => UnknownMember,
        "ASTER2005" => AmbiguousMember,
        "ASTER2006" => ConstructorProblem,
        "ASTER2007" => EnumProblem,
        "ASTER2008" => InvalidDeclaration,
        "ASTER2009" => DuplicateMethod,
        _ => MaxDepthOutOfRange,
    };
}
