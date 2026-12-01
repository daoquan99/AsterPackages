using Aster.Mediator.SourceGenerator.Model;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;

namespace Aster.Mediator.SourceGenerator;

/// <summary>
/// Emits a compile-time handler registration module for <c>Aster.Mediator</c> (tech-design-p6-p9 §5.3, ADR-022).
/// Every pipeline step carries a tracking name <c>Aster.&lt;Step&gt;</c>; models are symbol-free and value-equatable.
/// </summary>
[Generator(LanguageNames.CSharp)]
internal sealed class AsterMediatorGenerator : IIncrementalGenerator
{
    internal const string CompilationInfoStep = "Aster.CompilationInfo";
    internal const string HandlerCandidatesStep = "Aster.HandlerCandidates";
    internal const string HandlersStep = "Aster.Handlers";
    internal const string HandlerCollectionStep = "Aster.HandlerCollection";
    internal const string GenerationInputStep = "Aster.GenerationInput";
    internal const string GenerationModelStep = "Aster.GenerationModel";

    internal static readonly string GeneratorVersion =
        typeof(AsterMediatorGenerator).Assembly.GetName().Version?.ToString() ?? "0.0.0.0";

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var compilationInfo = context.CompilationProvider
            .Select(static (compilation, _) => HandlerDiscovery.DescribeCompilation(compilation))
            .WithTrackingName(CompilationInfoStep);

        var candidates = context.SyntaxProvider
            .CreateSyntaxProvider(
                static (node, _) => HandlerDiscovery.IsCandidate(node),
                static (syntaxContext, ct) => HandlerDiscovery.Transform(syntaxContext, ct))
            .WithTrackingName(HandlerCandidatesStep);

        var handlers = candidates
            .Where(static model => model is not null)
            .Select(static (model, _) => model!)
            .WithTrackingName(HandlersStep);

        var collected = handlers
            .Collect()
            .WithTrackingName(HandlerCollectionStep);

        var generation = collected
            .Combine(compilationInfo)
            .WithTrackingName(GenerationInputStep)
            .Select(static (input, _) => ModuleBuilder.Build(input.Left, input.Right, GeneratorVersion))
            .WithTrackingName(GenerationModelStep);

        context.RegisterSourceOutput(generation, static (spc, model) => Execute(spc, model));
    }

    private static void Execute(SourceProductionContext context, GenerationModel model)
    {
        foreach (var info in model.Diagnostics)
        {
            var descriptor = MediatorDiagnostics.Find(info.Id);
            if (descriptor is null)
            {
                continue;
            }

            var arguments = new object[info.Arguments.Count];
            for (var i = 0; i < arguments.Length; i++)
            {
                arguments[i] = info.Arguments[i];
            }

            context.ReportDiagnostic(Diagnostic.Create(descriptor, info.Location?.ToLocation() ?? Location.None, arguments));
        }

        if (model.HintName is not null && model.Source is not null)
        {
            context.AddSource(model.HintName, SourceText.From(model.Source, System.Text.Encoding.UTF8));
        }
    }
}
