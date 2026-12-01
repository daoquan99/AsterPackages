using Aster.Benchmarks.MappingModels;
using Mapster;

namespace Aster.Benchmarks.Comparison;

internal static class MappingParity
{
    public static void VerifyAll()
    {
        VerifyMapsterFlatteningDisabled();
        VerifyFlat();
        VerifyNested();
        VerifyCollection1000();
        VerifyWide50();
        VerifyRecordCtor();
        VerifyIntoExisting();
        VerifyNullableEnum();
    }

    private static void VerifyMapsterFlatteningDisabled()
    {
        var config = MapsterBenchmarkConfigFactory.CreateCompiledConfig();
        ParityAssertions.Require(
            config.Default.Settings.Unflattening == false,
            "Mapster Unflattening must be disabled for parity.");
        ParityAssertions.Require(
            !config.Default.Settings.ValueAccessingStrategies.Contains(ValueAccessingStrategy.FlattenMember),
            "Mapster Default.Settings must not include ValueAccessingStrategy.FlattenMember.");
        ParityAssertions.Require(
            config.Rules.All(r => !r.Settings.ValueAccessingStrategies.Contains(ValueAccessingStrategy.FlattenMember)),
            "Mapster rules must not include ValueAccessingStrategy.FlattenMember.");

        var mapper = new MapsterMapper.Mapper(config);
        var probe = mapper.Map<FlattenableProbeSource, FlattenableProbeDest>(
            new FlattenableProbeSource { Customer = new FlattenableProbeCustomer { Name = "ShouldNotFlatten" } });
        ParityAssertions.Require(
            string.IsNullOrEmpty(probe.CustomerName),
            $"Mapster flattening was not disabled (CustomerName='{probe.CustomerName}').");
    }

    private static void VerifyFlat()
    {
        var flat = new MappingFlatComparisonBenchmarks();
        flat.Setup();
        var expected = flat.HandWritten();
        ParityAssertions.AssertEqualJson(expected, flat.AsterRuntime(), "Flat", nameof(flat.AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, flat.AsterGenerated(), "Flat", nameof(flat.AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, flat.AsterGeneratedDirect(), "Flat", nameof(flat.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, flat.AutoMapper(), "Flat", nameof(flat.AutoMapper));
        ParityAssertions.AssertEqualJson(expected, flat.Mapperly(), "Flat", nameof(flat.Mapperly));
        ParityAssertions.AssertEqualJson(expected, flat.Mapster(), "Flat", nameof(flat.Mapster));
        ParityAssertions.AssertEqualJson(expected, flat.MapsterGenerated(), "Flat", nameof(flat.MapsterGenerated));
    }

    private static void VerifyNested()
    {
        var nested = new MappingNestedComparisonBenchmarks();
        nested.Setup();
        var expected = nested.HandWritten();
        ParityAssertions.AssertEqualJson(expected, nested.AsterRuntime(), "Nested", nameof(nested.AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, nested.AsterInline(), "Nested", nameof(nested.AsterInline));
        ParityAssertions.AssertEqualJson(expected, nested.AsterGenerated(), "Nested", nameof(nested.AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, nested.AsterGeneratedDirect(), "Nested", nameof(nested.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, nested.AutoMapper(), "Nested", nameof(nested.AutoMapper));
        ParityAssertions.AssertEqualJson(expected, nested.Mapperly(), "Nested", nameof(nested.Mapperly));
        ParityAssertions.AssertEqualJson(expected, nested.Mapster(), "Nested", nameof(nested.Mapster));
        ParityAssertions.AssertEqualJson(expected, nested.MapsterGenerated(), "Nested", nameof(nested.MapsterGenerated));
    }

    private static void VerifyCollection1000()
    {
        var bench = new MappingCollection1000Benchmarks();
        bench.Setup();
        var expected = bench.HandWritten();
        ParityAssertions.Require(expected.Items.Count == 1000, "Collection1000 fixture must contain 1000 items.");
        ParityAssertions.AssertEqualJson(expected, bench.AsterRuntime(), "Collection1000", nameof(bench.AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, bench.AsterInline(), "Collection1000", nameof(bench.AsterInline));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGenerated(), "Collection1000", nameof(bench.AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGeneratedDirect(), "Collection1000", nameof(bench.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, bench.AutoMapper(), "Collection1000", nameof(bench.AutoMapper));
        ParityAssertions.AssertEqualJson(expected, bench.Mapperly(), "Collection1000", nameof(bench.Mapperly));
        ParityAssertions.AssertEqualJson(expected, bench.Mapster(), "Collection1000", nameof(bench.Mapster));
        ParityAssertions.AssertEqualJson(expected, bench.MapsterGenerated(), "Collection1000", nameof(bench.MapsterGenerated));
    }

    private static void VerifyWide50()
    {
        ParityAssertions.Require(
            typeof(Wide50SourceDto).GetProperties().Length == 50 && typeof(Wide50DestDto).GetProperties().Length == 50,
            "Wide50 DTOs must declare exactly 50 public properties.");

        var bench = new MappingWide50Benchmarks();
        bench.Setup();
        var expected = bench.HandWritten();
        ParityAssertions.AssertEqualJson(expected, bench.AsterRuntime(), "Wide50", nameof(bench.AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGenerated(), "Wide50", nameof(bench.AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGeneratedDirect(), "Wide50", nameof(bench.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, bench.AutoMapper(), "Wide50", nameof(bench.AutoMapper));
        ParityAssertions.AssertEqualJson(expected, bench.Mapperly(), "Wide50", nameof(bench.Mapperly));
        ParityAssertions.AssertEqualJson(expected, bench.Mapster(), "Wide50", nameof(bench.Mapster));
        ParityAssertions.AssertEqualJson(expected, bench.MapsterGenerated(), "Wide50", nameof(bench.MapsterGenerated));
    }

    private static void VerifyRecordCtor()
    {
        ParityAssertions.Require(
            typeof(RecordCtorDestDto).GetConstructor(Type.EmptyTypes) is null,
            "RecordCtorDestDto must be a positional record without a parameterless constructor.");

        var bench = new MappingRecordCtorBenchmarks();
        bench.Setup();
        var expected = bench.HandWritten();
        ParityAssertions.AssertEqualJson(expected, bench.AsterRuntime(), "RecordCtor", nameof(bench.AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGenerated(), "RecordCtor", nameof(bench.AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGeneratedDirect(), "RecordCtor", nameof(bench.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, bench.AutoMapper(), "RecordCtor", nameof(bench.AutoMapper));
        ParityAssertions.AssertEqualJson(expected, bench.Mapperly(), "RecordCtor", nameof(bench.Mapperly));
        ParityAssertions.AssertEqualJson(expected, bench.Mapster(), "RecordCtor", nameof(bench.Mapster));
        ParityAssertions.AssertEqualJson(expected, bench.MapsterGenerated(), "RecordCtor", nameof(bench.MapsterGenerated));
    }

    private static void VerifyIntoExisting()
    {
        var bench = new MappingIntoExistingBenchmarks();
        bench.Setup();
        bench.VerifyFreshSeedOverwrite();
    }

    private static void VerifyNullableEnum()
    {
        var bench = new MappingNullableEnumBenchmarks();
        bench.Setup();
        var expected = bench.HandWritten();
        ParityAssertions.AssertEqualJson(expected, bench.AsterRuntime(), "NullableEnum", nameof(bench.AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGenerated(), "NullableEnum", nameof(bench.AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, bench.AsterGeneratedDirect(), "NullableEnum", nameof(bench.AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, bench.AutoMapper(), "NullableEnum", nameof(bench.AutoMapper));
        ParityAssertions.AssertEqualJson(expected, bench.Mapperly(), "NullableEnum", nameof(bench.Mapperly));
        ParityAssertions.AssertEqualJson(expected, bench.Mapster(), "NullableEnum", nameof(bench.Mapster));
        ParityAssertions.AssertEqualJson(expected, bench.MapsterGenerated(), "NullableEnum", nameof(bench.MapsterGenerated));
    }

    private sealed class FlattenableProbeCustomer
    {
        public string Name { get; set; } = string.Empty;
    }

    private sealed class FlattenableProbeSource
    {
        public FlattenableProbeCustomer Customer { get; set; } = new();
    }

    private sealed class FlattenableProbeDest
    {
        public string CustomerName { get; set; } = string.Empty;
    }
}
