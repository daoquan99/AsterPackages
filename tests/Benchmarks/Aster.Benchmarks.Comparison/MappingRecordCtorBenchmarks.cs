using System.Reflection;
using Aster.Benchmarks.Comparison.Mapping;
using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library class-to-positional-record (constructor) mapping comparison (tech-design-p10 §2.3, ADR-024).
/// </summary>
[MemoryDiagnoser]
public class MappingRecordCtorBenchmarks
{
    private Aster.Mapping.IMapper _asterRuntime = null!;
    private Aster.Mapping.IMapper _asterGenerated = null!;
    private global::AutoMapper.IMapper _autoMapper = null!;
    private MapperlyComparisonMapper _mapperly = null!;
    private MapsterMapper.IMapper _mapster = null!;
    private BenchmarkMapsterMapper _mapsterGenerated = null!;
    private RecordCtorSourceDto _source = null!;

    [GlobalSetup]
    public void Setup()
    {
        var runtimeConfig = new MappingConfiguration();
        typeof(MappingConfiguration)
            .GetProperty("InlineNestedMaps", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(runtimeConfig, false);
        runtimeConfig.CreateMap<RecordCtorSourceDto, RecordCtorDestDto>();
        _asterRuntime = runtimeConfig.BuildMapper();

        var generatedConfig = new MappingConfiguration();
        AsterGeneratedRecordCtorMappings.RegisterAsterMappings(generatedConfig);
        _asterGenerated = generatedConfig.BuildMapper();

        var autoMapperConfig = new MapperConfiguration(cfg => cfg.CreateMap<RecordCtorSourceDto, RecordCtorDestDto>());
        autoMapperConfig.AssertConfigurationIsValid();
        autoMapperConfig.CompileMappings();
        _autoMapper = autoMapperConfig.CreateMapper();

        _mapperly = new MapperlyComparisonMapper();
        _mapster = MapsterBenchmarkConfigFactory.CreateRuntimeMapper();
        _mapsterGenerated = new BenchmarkMapsterMapper();
        _source = MappingBenchmarkFixtures.CreateRecordCtorSource();

        var expected = HandWritten();
        ParityAssertions.Require(
            typeof(RecordCtorDestDto).GetConstructor(Type.EmptyTypes) is null,
            "RecordCtorDestDto must have no parameterless constructor.");
        ParityAssertions.AssertEqualJson(expected, AsterRuntime(), "RecordCtor", nameof(AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, AsterGenerated(), "RecordCtor", nameof(AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, AsterGeneratedDirect(), "RecordCtor", nameof(AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, AutoMapper(), "RecordCtor", nameof(AutoMapper));
        ParityAssertions.AssertEqualJson(expected, Mapperly(), "RecordCtor", nameof(Mapperly));
        ParityAssertions.AssertEqualJson(expected, Mapster(), "RecordCtor", nameof(Mapster));
        ParityAssertions.AssertEqualJson(expected, MapsterGenerated(), "RecordCtor", nameof(MapsterGenerated));
    }

    [Benchmark]
    public RecordCtorDestDto AsterRuntime() => _asterRuntime.Map<RecordCtorSourceDto, RecordCtorDestDto>(_source);

    [Benchmark]
    public RecordCtorDestDto AsterGenerated() => _asterGenerated.Map<RecordCtorSourceDto, RecordCtorDestDto>(_source);

    [Benchmark]
    public RecordCtorDestDto AsterGeneratedDirect() => AsterGeneratedRecordCtorMappings.MapRecordCtor(_source);

    [Benchmark]
    public RecordCtorDestDto AutoMapper() => _autoMapper.Map<RecordCtorSourceDto, RecordCtorDestDto>(_source);

    [Benchmark]
    public RecordCtorDestDto Mapperly() => _mapperly.MapRecordCtor(_source);

    [Benchmark]
    public RecordCtorDestDto Mapster() => _mapster.Map<RecordCtorSourceDto, RecordCtorDestDto>(_source);

    [Benchmark]
    public RecordCtorDestDto MapsterGenerated() => _mapsterGenerated.MapRecordCtor(_source);

    [Benchmark(Baseline = true)]
    public RecordCtorDestDto HandWritten() => HandWrittenComparisonMapper.MapRecordCtor(_source);
}
