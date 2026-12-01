using System.Reflection;
using Aster.Benchmarks.Comparison.Mapping;
using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library 3-level nested DTO + 10-item collection mapping comparison: ASTER runtime (inline off),
/// ASTER inline (inline on), ASTER generated (IMapper + direct), AutoMapper 14.0.0, Mapperly 4.3.1,
/// Mapster 10.0.14 (runtime + Mapster.Tool), and hand-written baseline (tech-design-p10 §2.3, ADR-024).
/// </summary>
[MemoryDiagnoser]
public class MappingNestedComparisonBenchmarks
{
    private Aster.Mapping.IMapper _asterRuntime = null!;
    private Aster.Mapping.IMapper _asterInline = null!;
    private Aster.Mapping.IMapper _asterGenerated = null!;
    private global::AutoMapper.IMapper _autoMapper = null!;
    private MapperlyComparisonMapper _mapperly = null!;
    private MapsterMapper.IMapper _mapster = null!;
    private BenchmarkMapsterMapper _mapsterGenerated = null!;
    private NestedOrderSourceDto _source = null!;

    [GlobalSetup]
    public void Setup()
    {
        _asterRuntime = BuildAsterMapper(inlineNestedMaps: false);
        _asterInline = BuildAsterMapper(inlineNestedMaps: true);

        var generatedConfig = new MappingConfiguration();
        AsterGeneratedNestedMappings.RegisterAsterMappings(generatedConfig);
        _asterGenerated = generatedConfig.BuildMapper();

        var autoMapperConfig = new MapperConfiguration(cfg =>
        {
            cfg.CreateMap<NestedAddressSourceDto, NestedAddressDestDto>();
            cfg.CreateMap<NestedCustomerSourceDto, NestedCustomerDestDto>();
            cfg.CreateMap<NestedOrderLineSourceDto, NestedOrderLineDestDto>();
            cfg.CreateMap<NestedOrderSourceDto, NestedOrderDestDto>();
        });
        autoMapperConfig.AssertConfigurationIsValid();
        autoMapperConfig.CompileMappings();
        _autoMapper = autoMapperConfig.CreateMapper();

        _mapperly = new MapperlyComparisonMapper();
        _mapster = MapsterBenchmarkConfigFactory.CreateRuntimeMapper();
        _mapsterGenerated = new BenchmarkMapsterMapper();
        _source = MappingBenchmarkFixtures.CreateNestedSource();

        var expected = HandWritten();
        ParityAssertions.Require(expected.Lines.Count == 10, "Nested fixture must contain 10 order lines.");
        ParityAssertions.Require(expected.Customer.PrimaryAddress.City == "New York", "Nested 3-level address must be mapped.");
        ParityAssertions.Require((int)_source.Status != (int)expected.Status, "Enum fixture must have distinct source and destination underlying values.");
        ParityAssertions.Require(expected.Status == OrderStatusDto.Shipped, "Enum mapping by name must map Shipped -> Shipped.");

        ParityAssertions.AssertEqualJson(expected, AsterRuntime(), "Nested", nameof(AsterRuntime));
        ParityAssertions.AssertEqualJson(expected, AsterInline(), "Nested", nameof(AsterInline));
        ParityAssertions.AssertEqualJson(expected, AsterGenerated(), "Nested", nameof(AsterGenerated));
        ParityAssertions.AssertEqualJson(expected, AsterGeneratedDirect(), "Nested", nameof(AsterGeneratedDirect));
        ParityAssertions.AssertEqualJson(expected, AutoMapper(), "Nested", nameof(AutoMapper));
        ParityAssertions.AssertEqualJson(expected, Mapperly(), "Nested", nameof(Mapperly));
        ParityAssertions.AssertEqualJson(expected, Mapster(), "Nested", nameof(Mapster));
        ParityAssertions.AssertEqualJson(expected, MapsterGenerated(), "Nested", nameof(MapsterGenerated));
    }

    [Benchmark]
    public NestedOrderDestDto AsterRuntime() => _asterRuntime.Map<NestedOrderSourceDto, NestedOrderDestDto>(_source);

    [Benchmark]
    public NestedOrderDestDto AsterInline() => _asterInline.Map<NestedOrderSourceDto, NestedOrderDestDto>(_source);

    [Benchmark]
    public NestedOrderDestDto AsterGenerated() => _asterGenerated.Map<NestedOrderSourceDto, NestedOrderDestDto>(_source);

    [Benchmark]
    public NestedOrderDestDto AsterGeneratedDirect() => AsterGeneratedNestedMappings.MapNested(_source);

    [Benchmark]
    public NestedOrderDestDto AutoMapper() => _autoMapper.Map<NestedOrderSourceDto, NestedOrderDestDto>(_source);

    [Benchmark]
    public NestedOrderDestDto Mapperly() => _mapperly.MapNested(_source);

    [Benchmark]
    public NestedOrderDestDto Mapster() => _mapster.Map<NestedOrderSourceDto, NestedOrderDestDto>(_source);

    [Benchmark]
    public NestedOrderDestDto MapsterGenerated() => _mapsterGenerated.MapNested(_source);

    [Benchmark(Baseline = true)]
    public NestedOrderDestDto HandWritten() => HandWrittenComparisonMapper.MapNested(_source);

    private static Aster.Mapping.IMapper BuildAsterMapper(bool inlineNestedMaps)
    {
        var config = new MappingConfiguration();
        var inlineProp = typeof(MappingConfiguration).GetProperty("InlineNestedMaps", BindingFlags.Instance | BindingFlags.NonPublic);
        ParityAssertions.Require(inlineProp is not null, "Missing internal property MappingConfiguration.InlineNestedMaps.");
        inlineProp!.SetValue(config, inlineNestedMaps);
        ParityAssertions.Require((bool)inlineProp.GetValue(config)! == inlineNestedMaps, "Failed to toggle InlineNestedMaps.");

        config.CreateMap<NestedAddressSourceDto, NestedAddressDestDto>();
        config.CreateMap<NestedCustomerSourceDto, NestedCustomerDestDto>();
        config.CreateMap<NestedOrderLineSourceDto, NestedOrderLineDestDto>();
        config.CreateMap<NestedOrderSourceDto, NestedOrderDestDto>();
        return config.BuildMapper();
    }
}
