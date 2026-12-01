using Aster.Benchmarks.MappingModels;
using Aster.Benchmarks.MappingModels.MapsterGenerated;
using Aster.Mapping;
using AutoMapper;
using Riok.Mapperly.Abstractions;

namespace Aster.Benchmarks.ColdStart;

internal static partial class ColdStartCases
{
    [ColdStartCase("mapping.aster-runtime")]
    public static FlatDestDto MapAsterRuntime()
    {
        var config = new MappingConfiguration();
        config.CreateMap<FlatSourceDto, FlatDestDto>();
        var mapper = config.BuildMapper();
        var source = MappingBenchmarkFixtures.CreateFlatSource();
        return VerifyFlatResult(mapper.Map<FlatSourceDto, FlatDestDto>(source), source);
    }

    [ColdStartCase("mapping.aster-generated")]
    public static FlatDestDto MapAsterGenerated()
    {
        var config = new MappingConfiguration();
        AsterGeneratedColdStartFlatMappings.RegisterAsterMappings(config);
        var mapper = config.BuildMapper();
        var source = MappingBenchmarkFixtures.CreateFlatSource();
        return VerifyFlatResult(mapper.Map<FlatSourceDto, FlatDestDto>(source), source);
    }

    [ColdStartCase("mapping.automapper")]
    public static FlatDestDto MapAutoMapper()
    {
        var config = new MapperConfiguration(cfg => cfg.CreateMap<FlatSourceDto, FlatDestDto>());
        config.AssertConfigurationIsValid();
        config.CompileMappings();
        var mapper = config.CreateMapper();
        var source = MappingBenchmarkFixtures.CreateFlatSource();
        return VerifyFlatResult(mapper.Map<FlatSourceDto, FlatDestDto>(source), source);
    }

    [ColdStartCase("mapping.mapperly")]
    public static FlatDestDto MapMapperly()
    {
        var mapper = new MapperlyColdStartFlatMapper();
        var source = MappingBenchmarkFixtures.CreateFlatSource();
        return VerifyFlatResult(mapper.MapFlat(source), source);
    }

    [ColdStartCase("mapping.mapster")]
    public static FlatDestDto MapMapster()
    {
        var mapper = MapsterBenchmarkConfigFactory.CreateFlatRuntimeMapper();
        var source = MappingBenchmarkFixtures.CreateFlatSource();
        return VerifyFlatResult(mapper.Map<FlatSourceDto, FlatDestDto>(source), source);
    }

    [ColdStartCase("mapping.mapster-tool")]
    public static FlatDestDto MapMapsterTool()
    {
        var mapper = new BenchmarkMapsterMapper();
        var source = MappingBenchmarkFixtures.CreateFlatSource();
        return VerifyFlatResult(mapper.MapFlat(source), source);
    }

    [ColdStartCase("mapping.handwritten")]
    public static FlatDestDto MapHandWritten()
    {
        var source = MappingBenchmarkFixtures.CreateFlatSource();
        return VerifyFlatResult(MapFlatHandWritten(source), source);
    }

    private static FlatDestDto VerifyFlatResult(FlatDestDto result, FlatSourceDto source)
    {
        if (result.Id != source.Id
            || !string.Equals(result.Code, source.Code, StringComparison.Ordinal)
            || !string.Equals(result.Email, source.Email, StringComparison.Ordinal)
            || result.Total != source.Total)
        {
            throw new InvalidOperationException("Cold-start mapping parity mismatch.");
        }

        return result;
    }

    private static FlatDestDto MapFlatHandWritten(FlatSourceDto source) => new()
    {
        Id = source.Id,
        Code = source.Code,
        FirstName = source.FirstName,
        LastName = source.LastName,
        Email = source.Email,
        Age = source.Age,
        Score = source.Score,
        Total = source.Total,
        IsActive = source.IsActive,
        CreatedAtUtc = source.CreatedAtUtc,
    };
}

[GenerateMappings]
internal static partial class AsterGeneratedColdStartFlatMappings
{
    public static partial FlatDestDto MapFlat(FlatSourceDto source);
}

[Mapper]
internal sealed partial class MapperlyColdStartFlatMapper
{
    public partial FlatDestDto MapFlat(FlatSourceDto source);
}
