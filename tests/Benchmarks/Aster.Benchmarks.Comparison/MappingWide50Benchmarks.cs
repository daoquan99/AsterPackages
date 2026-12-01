using System.Reflection;
using Aster.Benchmarks.Comparison.Mapping;
using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library wide DTO (50 properties across int, long, string, decimal, DateTime, Guid, bool, double)
/// mapping comparison (tech-design-p10 §2.3, ADR-024).
/// </summary>
[MemoryDiagnoser]
public class MappingWide50Benchmarks
{
    private Aster.Mapping.IMapper _asterRuntime = null!;
    private Aster.Mapping.IMapper _asterGenerated = null!;
    private global::AutoMapper.IMapper _autoMapper = null!;
    private MapperlyComparisonMapper _mapperly = null!;
    private MapsterMapper.IMapper _mapster = null!;
    private BenchmarkMapsterMapper _mapsterGenerated = null!;
    private Wide50SourceDto _source = null!;

    [GlobalSetup]
    public void Setup()
    {
        var runtimeConfig = new MappingConfiguration();
        typeof(MappingConfiguration)
            .GetProperty("InlineNestedMaps", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(runtimeConfig, false);
        runtimeConfig.CreateMap<Wide50SourceDto, Wide50DestDto>();
        _asterRuntime = runtimeConfig.BuildMapper();

        var generatedConfig = new MappingConfiguration();
        AsterGeneratedWide50Mappings.RegisterAsterMappings(generatedConfig);
        _asterGenerated = generatedConfig.BuildMapper();

        var autoMapperConfig = new MapperConfiguration(cfg => cfg.CreateMap<Wide50SourceDto, Wide50DestDto>());
        autoMapperConfig.AssertConfigurationIsValid();
        autoMapperConfig.CompileMappings();
        _autoMapper = autoMapperConfig.CreateMapper();

        _mapperly = new MapperlyComparisonMapper();
        _mapster = MapsterBenchmarkConfigFactory.CreateRuntimeMapper();
        _mapsterGenerated = new BenchmarkMapsterMapper();
        _source = MappingBenchmarkFixtures.CreateWide50Source();

        var expected = HandWritten();
        ParityAssertions.Require(typeof(Wide50DestDto).GetProperties().Length == 50, "Wide50DestDto must declare 50 properties.");
        ParityAssertions.AssertEqualJson(expected, AsterRuntime(), "Wide50", nameof(AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, AsterGenerated(), "Wide50", nameof(AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, AsterGeneratedDirect(), "Wide50", nameof(AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, AutoMapper(), "Wide50", nameof(AutoMapper));
        ParityAssertions.AssertEqualJson(expected, Mapperly(), "Wide50", nameof(Mapperly));
        ParityAssertions.AssertEqualJson(expected, Mapster(), "Wide50", nameof(Mapster));
        ParityAssertions.AssertEqualJson(expected, MapsterGenerated(), "Wide50", nameof(MapsterGenerated));
    }

    [Benchmark]
    public Wide50DestDto AsterRuntime() => _asterRuntime.Map<Wide50SourceDto, Wide50DestDto>(_source);

    [Benchmark]
    public Wide50DestDto AsterGenerated() => _asterGenerated.Map<Wide50SourceDto, Wide50DestDto>(_source);

    [Benchmark]
    public Wide50DestDto AsterGeneratedDirect() => AsterGeneratedWide50Mappings.MapWide50(_source);

    [Benchmark]
    public Wide50DestDto AutoMapper() => _autoMapper.Map<Wide50SourceDto, Wide50DestDto>(_source);

    [Benchmark]
    public Wide50DestDto Mapperly() => _mapperly.MapWide50(_source);

    [Benchmark]
    public Wide50DestDto Mapster() => _mapster.Map<Wide50SourceDto, Wide50DestDto>(_source);

    [Benchmark]
    public Wide50DestDto MapsterGenerated() => _mapsterGenerated.MapWide50(_source);

    [Benchmark(Baseline = true)]
    public Wide50DestDto HandWritten() => HandWrittenComparisonMapper.MapWide50(_source);
}
