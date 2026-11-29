using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator;

[Generator(LanguageNames.CSharp)]
internal sealed class AsterMappingGenerator : IIncrementalGenerator
{
    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        // Planned: w1-mapping
    }
}
