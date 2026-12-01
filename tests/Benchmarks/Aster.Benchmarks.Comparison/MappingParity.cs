namespace Aster.Benchmarks.Comparison;

internal static class MappingParity
{
    public static void VerifyAll()
    {
        var flat = new MappingFlatComparisonBenchmarks();
        flat.Setup();
        var expectedFlat = flat.HandWritten();
        ParityAssertions.AssertEqualJson(expectedFlat, flat.AsterRuntime(), "Flat", nameof(flat.AsterRuntime));
        ParityAssertions.AssertEqualJson(expectedFlat, flat.AsterGenerated(), "Flat", nameof(flat.AsterGenerated));
        ParityAssertions.AssertEqualJson(expectedFlat, flat.AsterGeneratedDirect(), "Flat", nameof(flat.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expectedFlat, flat.AutoMapper(), "Flat", nameof(flat.AutoMapper));
        ParityAssertions.AssertEqualJson(expectedFlat, flat.Mapperly(), "Flat", nameof(flat.Mapperly));

        var nested = new MappingNestedComparisonBenchmarks();
        nested.Setup();
        var expectedNested = nested.HandWritten();
        ParityAssertions.AssertEqualJson(expectedNested, nested.AsterRuntime(), "Nested", nameof(nested.AsterRuntime));
        ParityAssertions.AssertEqualJson(expectedNested, nested.AsterInline(), "Nested", nameof(nested.AsterInline));
        ParityAssertions.AssertEqualJson(expectedNested, nested.AsterGenerated(), "Nested", nameof(nested.AsterGenerated));
        ParityAssertions.AssertEqualJson(expectedNested, nested.AsterGeneratedDirect(), "Nested", nameof(nested.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expectedNested, nested.AutoMapper(), "Nested", nameof(nested.AutoMapper));
        ParityAssertions.AssertEqualJson(expectedNested, nested.Mapperly(), "Nested", nameof(nested.Mapperly));
    }
}
