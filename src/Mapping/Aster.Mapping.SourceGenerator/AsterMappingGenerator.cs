using Aster.Mapping.SourceGenerator.Model;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Aster.Mapping.SourceGenerator;

/// <summary>
/// Incremental generator implementing <c>[GenerateMappings]</c> partial mapping methods (tech-design-p6-p9 §5.4, ADR-022).
/// Every pipeline step carries a <c>WithTrackingName("Aster.*")</c>; models hold no symbols (§R1.8 NIT16).
/// </summary>
[Generator(LanguageNames.CSharp)]
internal sealed class AsterMappingGenerator : IIncrementalGenerator
{
    public const string ClassesStep = "Aster.MappingClasses";
    public const string SourcesStep = "Aster.MappingSources";
    public const string FilesStep = "Aster.MappingFiles";
    public const string DiagnosticsStep = "Aster.MappingDiagnostics";

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var classes = context.SyntaxProvider
            .ForAttributeWithMetadataName(
                MappingClassAnalyzer.GenerateMappingsAttribute,
                static (node, _) => node is ClassDeclarationSyntax,
                static (ctx, ct) => MappingClassAnalyzer.Analyze(ctx, ct))
            .WithTrackingName(ClassesStep);

        var files = classes
            .Where(static model => model.Source is not null)
            .WithTrackingName(SourcesStep)
            .Select(static (model, _) => new GeneratedFile(model.HintName, model.Source!))
            .WithTrackingName(FilesStep);

        var diagnostics = classes
            .SelectMany(static (model, _) => model.Diagnostics)
            .WithTrackingName(DiagnosticsStep);

        context.RegisterSourceOutput(files, static (spc, file) => spc.AddSource(file.HintName, file.Source));
        context.RegisterSourceOutput(diagnostics, static (spc, info) => spc.ReportDiagnostic(MappingClassAnalyzer.ToDiagnostic(info)));
    }
}
