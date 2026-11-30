using Aster.Mediator.SourceGenerator;
using Microsoft.CodeAnalysis;

namespace Aster.Mediator.SourceGenerator.Tests;

public sealed class MediatorGeneratorScaffoldTests
{
    [Fact]
    public void Generator_IsIncrementalGenerator()
    {
        IIncrementalGenerator generator = new AsterMediatorGenerator();
        Assert.NotNull(generator);
    }
}
