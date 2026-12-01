using System.Reflection;
using Aster.Benchmarks.Comparison.Mapping;
using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library nullable primitives, enum-to-string, string-to-enum, enum-to-enum (by name, distinct numeric values),
/// and nullable enum-to-enum mapping comparison (tech-design-p10 §2.3, ADR-024).
/// </summary>
[MemoryDiagnoser]
public class MappingNullableEnumBenchmarks
{
    private Aster.Mapping.IMapper _asterRuntime = null!;
    private Aster.Mapping.IMapper _asterGenerated = null!;
    private global::AutoMapper.IMapper _autoMapper = null!;
    private MapperlyComparisonMapper _mapperly = null!;
    private MapsterMapper.IMapper _mapster = null!;
    private BenchmarkMapsterMapper _mapsterGenerated = null!;
    private NullableEnumSourceDto _source = null!;

    [GlobalSetup]
    public void Setup()
    {
        var runtimeConfig = new MappingConfiguration();
        typeof(MappingConfiguration)
            .GetProperty("InlineNestedMaps", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(runtimeConfig, false);
        runtimeConfig.CreateMap<NullableEnumSourceDto, NullableEnumDestDto>();
        _asterRuntime = runtimeConfig.BuildMapper();

        var generatedConfig = new MappingConfiguration();
        AsterGeneratedNullableEnumMappings.RegisterAsterMappings(generatedConfig);
        _asterGenerated = generatedConfig.BuildMapper();

        var autoMapperConfig = new MapperConfiguration(cfg => cfg.CreateMap<NullableEnumSourceDto, NullableEnumDestDto>());
        autoMapperConfig.AssertConfigurationIsValid();
        autoMapperConfig.CompileMappings();
        _autoMapper = autoMapperConfig.CreateMapper();

        _mapperly = new MapperlyComparisonMapper();
        _mapster = MapsterBenchmarkConfigFactory.CreateRuntimeMapper();
        _mapsterGenerated = new BenchmarkMapsterMapper();
        _source = MappingBenchmarkFixtures.CreateNullableEnumSource();

        var expected = HandWritten();
        ParityAssertions.Require(expected.NonNullInt == 42 && expected.NullInt is null, "Nullable int fixture mismatch.");
        ParityAssertions.Require(expected.NonNullLong == 9_000_000_001L && expected.NullLong is null, "Nullable long fixture mismatch.");
        ParityAssertions.Require(expected.StatusText == "Shipped", "Enum -> string fixture mismatch.");
        ParityAssertions.Require(expected.ParsedStatus == OrderStatus.Confirmed, "String -> enum fixture mismatch.");
        ParityAssertions.Require((int)_source.MappedStatus != (int)expected.MappedStatus, "Enum -> enum fixture must have distinct numeric values.");
        ParityAssertions.Require(expected.MappedStatus == OrderStatusDto.Shipped, "Enum -> enum by name mismatch.");
        ParityAssertions.Require(
            _source.NullableMappedStatus.HasValue
            && expected.NullableMappedStatus.HasValue
            && (int)_source.NullableMappedStatus.Value != (int)expected.NullableMappedStatus.Value
            && expected.NullableMappedStatus.Value == OrderStatusDto.Pending,
            "Nullable enum -> nullable enum by name mismatch.");
        ParityAssertions.Require(expected.NullMappedStatus is null, "Null enum? -> enum? must remain null.");

        ParityAssertions.AssertEqualJson(expected, AsterRuntime(), "NullableEnum", nameof(AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, AsterGenerated(), "NullableEnum", nameof(AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, AsterGeneratedDirect(), "NullableEnum", nameof(AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, AutoMapper(), "NullableEnum", nameof(AutoMapper));
        ParityAssertions.AssertEqualJson(expected, Mapperly(), "NullableEnum", nameof(Mapperly));
        ParityAssertions.AssertEqualJson(expected, Mapster(), "NullableEnum", nameof(Mapster));
        ParityAssertions.AssertEqualJson(expected, MapsterGenerated(), "NullableEnum", nameof(MapsterGenerated));
    }

    [Benchmark]
    public NullableEnumDestDto AsterRuntime() => _asterRuntime.Map<NullableEnumSourceDto, NullableEnumDestDto>(_source);

    [Benchmark]
    public NullableEnumDestDto AsterGenerated() => _asterGenerated.Map<NullableEnumSourceDto, NullableEnumDestDto>(_source);

    [Benchmark]
    public NullableEnumDestDto AsterGeneratedDirect() => AsterGeneratedNullableEnumMappings.MapNullableEnum(_source);

    [Benchmark]
    public NullableEnumDestDto AutoMapper() => _autoMapper.Map<NullableEnumSourceDto, NullableEnumDestDto>(_source);

    [Benchmark]
    public NullableEnumDestDto Mapperly() => _mapperly.MapNullableEnum(_source);

    [Benchmark]
    public NullableEnumDestDto Mapster() => _mapster.Map<NullableEnumSourceDto, NullableEnumDestDto>(_source);

    [Benchmark]
    public NullableEnumDestDto MapsterGenerated() => _mapsterGenerated.MapNullableEnum(_source);

    [Benchmark(Baseline = true)]
    public NullableEnumDestDto HandWritten() => HandWrittenComparisonMapper.MapNullableEnum(_source);
}
