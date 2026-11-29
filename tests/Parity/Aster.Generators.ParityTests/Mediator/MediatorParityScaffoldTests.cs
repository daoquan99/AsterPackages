using Aster.Mediator;

namespace Aster.Generators.ParityTests.Mediator;

public sealed class MediatorParityScaffoldTests
{
    [Fact]
    public void MediatorGeneratedContracts_AndInternalCounters_AreAccessible()
    {
        var options = new AsterMediatorOptions();
        Assert.True(options.UseGeneratedRegistrations);
        Assert.Equal(0, options.ReflectionScanCount);
        Assert.Equal(0, options.GeneratedModuleUseCount);
    }
}
