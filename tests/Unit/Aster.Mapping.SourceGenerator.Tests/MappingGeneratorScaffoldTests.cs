using Aster.Mapping.SourceGenerator;
using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator.Tests;

public sealed class MappingGeneratorScaffoldTests
{
    [Fact]
    public void Generator_IsIncrementalGenerator()
    {
        IIncrementalGenerator generator = new AsterMappingGenerator();
        Assert.NotNull(generator);
    }
}
