using System.Reflection;
using Aster.Benchmarks.Comparison.Mapping;
using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library 1000-element <c>List&lt;Src&gt;</c> to <c>List&lt;Dto&gt;</c> mapping comparison (tech-design-p10 §2.3, ADR-024).
/// Wrapped in a minimal container DTO (<see cref="Collection1000SourceDto"/> / <see cref="Collection1000DestDto"/>) because
/// ASTER maps collections as DTO members rather than top-level <c>CreateMap&lt;List&lt;S&gt;, List&lt;D&gt;&gt;</c>.
/// </summary>
[MemoryDiagnoser]
public class MappingCollection1000Benchmarks
{
    private Aster.Mapping.IMapper _asterRuntime = null!;
    private Aster.Mapping.IMapper _asterInline = null!;
    private Aster.Mapping.IMapper _asterGenerated = null!;
    private global::AutoMapper.IMapper _autoMapper = null!;
    private MapperlyComparisonMapper _mapperly = null!;
    private MapsterMapper.IMapper _mapster = null!;
    private BenchmarkMapsterMapper _mapsterGenerated = null!;
    private Collection1000SourceDto _source = null!;

    [GlobalSetup]
    public void Setup()
    {
        _asterRuntime = BuildAsterMapper(inlineNestedMaps: false);
        _asterInline = BuildAsterMapper(inlineNestedMaps: true);

        var generatedConfig = new MappingConfiguration();
        AsterGeneratedCollection1000Mappings.RegisterAsterMappings(generatedConfig);
        _asterGenerated = generatedConfig.BuildMapper();

        var autoMapperConfig = new MapperConfiguration(cfg =>
        {
            cfg.CreateMap<CollectionItemSourceDto, CollectionItemDestDto>();
            cfg.CreateMap<Collection1000SourceDto, Collection1000DestDto>();
        });
        autoMapperConfig.AssertConfigurationIsValid();
        autoMapperConfig.CompileMappings();
        _autoMapper = autoMapperConfig.CreateMapper();

        _mapperly = new MapperlyComparisonMapper();
        _mapster = MapsterBenchmarkConfigFactory.CreateRuntimeMapper();
        _mapsterGenerated = new BenchmarkMapsterMapper();
        _source = MappingBenchmarkFixtures.CreateCollection1000Source();

        var expected = HandWritten();
        ParityAssertions.Require(expected.Items.Count == 1000, "Collection1000 fixture must contain 1000 items.");
        ParityAssertions.AssertEqualJson(expected, AsterRuntime(), "Collection1000", nameof(AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, AsterInline(), "Collection1000", nameof(AsterInline));
        ParityAssertions.AssertEqualJson(expected, AsterGenerated(), "Collection1000", nameof(AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, AsterGeneratedDirect(), "Collection1000", nameof(AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, AutoMapper(), "Collection1000", nameof(AutoMapper));
        ParityAssertions.AssertEqualJson(expected, Mapperly(), "Collection1000", nameof(Mapperly));
        ParityAssertions.AssertEqualJson(expected, Mapster(), "Collection1000", nameof(Mapster));
        ParityAssertions.AssertEqualJson(expected, MapsterGenerated(), "Collection1000", nameof(MapsterGenerated));
    }

    [Benchmark]
    public Collection1000DestDto AsterRuntime() => _asterRuntime.Map<Collection1000SourceDto, Collection1000DestDto>(_source);

    [Benchmark]
    public Collection1000DestDto AsterInline() => _asterInline.Map<Collection1000SourceDto, Collection1000DestDto>(_source);

    [Benchmark]
    public Collection1000DestDto AsterGenerated() => _asterGenerated.Map<Collection1000SourceDto, Collection1000DestDto>(_source);

    [Benchmark]
    public Collection1000DestDto AsterGeneratedDirect() => AsterGeneratedCollection1000Mappings.MapCollection1000(_source);

    [Benchmark]
    public Collection1000DestDto AutoMapper() => _autoMapper.Map<Collection1000SourceDto, Collection1000DestDto>(_source);

    [Benchmark]
    public Collection1000DestDto Mapperly() => _mapperly.MapCollection1000(_source);

    [Benchmark]
    public Collection1000DestDto Mapster() => _mapster.Map<Collection1000SourceDto, Collection1000DestDto>(_source);

    [Benchmark]
    public Collection1000DestDto MapsterGenerated() => _mapsterGenerated.MapCollection1000(_source);

    [Benchmark(Baseline = true)]
    public Collection1000DestDto HandWritten() => HandWrittenComparisonMapper.MapCollection1000(_source);

    private static Aster.Mapping.IMapper BuildAsterMapper(bool inlineNestedMaps)
    {
        var config = new MappingConfiguration();
        var inlineProp = typeof(MappingConfiguration).GetProperty("InlineNestedMaps", BindingFlags.Instance | BindingFlags.NonPublic);
        ParityAssertions.Require(inlineProp is not null, "Missing internal property MappingConfiguration.InlineNestedMaps.");
        inlineProp!.SetValue(config, inlineNestedMaps);
        ParityAssertions.Require((bool)inlineProp.GetValue(config)! == inlineNestedMaps, "Failed to toggle InlineNestedMaps.");

        config.CreateMap<CollectionItemSourceDto, CollectionItemDestDto>();
        config.CreateMap<Collection1000SourceDto, Collection1000DestDto>();
        return config.BuildMapper();
    }
}
