using System.Reflection;
using Aster.Benchmarks.Comparison.Mapping;
using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library map-into-existing-destination comparison on Flat10 DTO (tech-design-p10 §2.3, ADR-024).
/// </summary>
[MemoryDiagnoser]
public class MappingIntoExistingBenchmarks
{
    private Aster.Mapping.IMapper _asterRuntime = null!;
    private Aster.Mapping.IMapper _asterGenerated = null!;
    private global::AutoMapper.IMapper _autoMapper = null!;
    private MapperlyComparisonMapper _mapperly = null!;
    private MapsterMapper.IMapper _mapster = null!;
    private BenchmarkMapsterMapper _mapsterGenerated = null!;
    private FlatSourceDto _source = null!;
    private FlatDestDto _dest = null!;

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
        _dest = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();

        VerifyFreshSeedOverwrite();
    }

    internal void VerifyFreshSeedOverwrite()
    {
        var expected = HandWrittenComparisonMapper.MapFlat(_source);

        var hwSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        var hwResult = HandWrittenComparisonMapper.MapFlatInto(_source, hwSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, hwSeed, hwResult, "IntoExisting", nameof(HandWritten));

        var rtSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        var rtResult = _asterRuntime.Map(_source, rtSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, rtSeed, rtResult, "IntoExisting", nameof(AsterRuntime));

        var genSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        var genResult = _asterGenerated.Map(_source, genSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, genSeed, genResult, "IntoExisting", nameof(AsterGenerated));

        var dirSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        AsterGeneratedFlatMappings.MapFlatInto(_source, dirSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, dirSeed, dirSeed, "IntoExisting", nameof(AsterGeneratedDirect));

        var amSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        var amResult = _autoMapper.Map(_source, amSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, amSeed, amResult, "IntoExisting", nameof(AutoMapper));

        var mlSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        _mapperly.MapFlatInto(_source, mlSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, mlSeed, mlSeed, "IntoExisting", nameof(Mapperly));

        var msSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        var msResult = _mapster.Map(_source, msSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, msSeed, msResult, "IntoExisting", nameof(Mapster));

        var mgSeed = MappingBenchmarkFixtures.CreateExistingFlatDestSeed();
        var mgResult = _mapsterGenerated.MapFlatInto(_source, mgSeed);
        ParityAssertions.AssertIntoExistingEqualJson(expected, mgSeed, mgResult, "IntoExisting", nameof(MapsterGenerated));
    }

    [Benchmark]
    public FlatDestDto AsterRuntime() => _asterRuntime.Map(_source, _dest);

    [Benchmark]
    public FlatDestDto AsterGenerated() => _asterGenerated.Map(_source, _dest);

    [Benchmark]
    public FlatDestDto AsterGeneratedDirect()
    {
        AsterGeneratedFlatMappings.MapFlatInto(_source, _dest);
        return _dest;
    }

    [Benchmark]
    public FlatDestDto AutoMapper() => _autoMapper.Map(_source, _dest);

    [Benchmark]
    public FlatDestDto Mapperly()
    {
        _mapperly.MapFlatInto(_source, _dest);
        return _dest;
    }

    [Benchmark]
    public FlatDestDto Mapster() => _mapster.Map(_source, _dest);

    [Benchmark]
    public FlatDestDto MapsterGenerated() => _mapsterGenerated.MapFlatInto(_source, _dest);

    [Benchmark(Baseline = true)]
    public FlatDestDto HandWritten() => HandWrittenComparisonMapper.MapFlatInto(_source, _dest);
}
