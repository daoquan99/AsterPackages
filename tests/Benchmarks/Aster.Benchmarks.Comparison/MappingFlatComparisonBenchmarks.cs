using System.Reflection;
using Aster.Benchmarks.Comparison.Mapping;
using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library flat DTO (10 properties) mapping comparison: ASTER runtime, ASTER generated (IMapper + direct),
/// AutoMapper 14.0.0, Mapperly 4.3.1, Mapster 10.0.14 (runtime + Mapster.Tool), and hand-written baseline
/// (tech-design-p10 §2.3, ADR-024).
/// </summary>
[MemoryDiagnoser]
public class MappingFlatComparisonBenchmarks
{
    private Aster.Mapping.IMapper _asterRuntime = null!;
    private Aster.Mapping.IMapper _asterGenerated = null!;
    private global::AutoMapper.IMapper _autoMapper = null!;
    private MapperlyComparisonMapper _mapperly = null!;
    private MapsterMapper.IMapper _mapster = null!;
    private BenchmarkMapsterMapper _mapsterGenerated = null!;
    private FlatSourceDto _source = null!;

    [GlobalSetup]
    public void Setup()
    {
        var runtimeConfig = new MappingConfiguration();
        typeof(MappingConfiguration)
            .GetProperty("InlineNestedMaps", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(runtimeConfig, false);
        runtimeConfig.CreateMap<FlatSourceDto, FlatDestDto>();
        _asterRuntime = runtimeConfig.BuildMapper();

        var generatedConfig = new MappingConfiguration();
        AsterGeneratedFlatMappings.RegisterAsterMappings(generatedConfig);
        _asterGenerated = generatedConfig.BuildMapper();

        var autoMapperConfig = new MapperConfiguration(cfg => cfg.CreateMap<FlatSourceDto, FlatDestDto>());
        autoMapperConfig.AssertConfigurationIsValid();
        autoMapperConfig.CompileMappings();
        _autoMapper = autoMapperConfig.CreateMapper();

        _mapperly = new MapperlyComparisonMapper();
        _mapster = MapsterBenchmarkConfigFactory.CreateRuntimeMapper();
        _mapsterGenerated = new BenchmarkMapsterMapper();
        _source = MappingBenchmarkFixtures.CreateFlatSource();

        var expected = HandWritten();
        ParityAssertions.AssertEqualJson(expected, AsterRuntime(), "Flat", nameof(AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, AsterGenerated(), "Flat", nameof(AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, AsterGeneratedDirect(), "Flat", nameof(AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, AutoMapper(), "Flat", nameof(AutoMapper));
        ParityAssertions.AssertEqualJson(expected, Mapperly(), "Flat", nameof(Mapperly));
        ParityAssertions.AssertEqualJson(expected, Mapster(), "Flat", nameof(Mapster));
        ParityAssertions.AssertEqualJson(expected, MapsterGenerated(), "Flat", nameof(MapsterGenerated));
    }

    [Benchmark]
    public FlatDestDto AsterRuntime() => _asterRuntime.Map<FlatSourceDto, FlatDestDto>(_source);

    [Benchmark]
    public FlatDestDto AsterGenerated() => _asterGenerated.Map<FlatSourceDto, FlatDestDto>(_source);

    [Benchmark]
    public FlatDestDto AsterGeneratedDirect() => AsterGeneratedFlatMappings.MapFlat(_source);

    [Benchmark]
    public FlatDestDto AutoMapper() => _autoMapper.Map<FlatSourceDto, FlatDestDto>(_source);

    [Benchmark]
    public FlatDestDto Mapperly() => _mapperly.MapFlat(_source);

    [Benchmark]
    public FlatDestDto Mapster() => _mapster.Map<FlatSourceDto, FlatDestDto>(_source);

    [Benchmark]
    public FlatDestDto MapsterGenerated() => _mapsterGenerated.MapFlat(_source);

    [Benchmark(Baseline = true)]
    public FlatDestDto HandWritten() => HandWrittenComparisonMapper.MapFlat(_source);
}
