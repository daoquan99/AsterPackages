using Aster.Mapping;

namespace Aster.Generators.ParityTests.Mapping;

public sealed class MappingParityScaffoldTests
{
    [Fact]
    public void MappingGeneratedContracts_AndInternalSwitch_AreAccessible()
    {
        var config = new MappingConfiguration();
        Assert.True(config.InlineNestedMaps);
        Assert.NotNull(typeof(GenerateMappingsAttribute));
    }
}
