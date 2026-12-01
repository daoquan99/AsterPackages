using Mapster;

namespace Aster.Benchmarks.MappingModels;

[Mapper]
public interface IBenchmarkMapsterMapper
{
    FlatDestDto MapFlat(FlatSourceDto source);

    FlatDestDto MapFlatInto(FlatSourceDto source, FlatDestDto destination);

    NestedOrderDestDto MapNested(NestedOrderSourceDto source);

    Collection1000DestDto MapCollection1000(Collection1000SourceDto source);

    Wide50DestDto MapWide50(Wide50SourceDto source);

    RecordCtorDestDto MapRecordCtor(RecordCtorSourceDto source);

    NullableEnumDestDto MapNullableEnum(NullableEnumSourceDto source);
}

public sealed class BenchmarkMapsterRegister : IRegister
{
    public void Register(TypeAdapterConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);

        DisableFlattening(config);
        config.Default.EnumMappingStrategy(EnumMappingStrategy.ByName);

        config.NewConfig<FlatSourceDto, FlatDestDto>();
        config.NewConfig<NestedAddressSourceDto, NestedAddressDestDto>();
        config.NewConfig<NestedCustomerSourceDto, NestedCustomerDestDto>();
        config.NewConfig<NestedOrderLineSourceDto, NestedOrderLineDestDto>();
        config.NewConfig<NestedOrderSourceDto, NestedOrderDestDto>();
        config.NewConfig<CollectionItemSourceDto, CollectionItemDestDto>();
        config.NewConfig<Collection1000SourceDto, Collection1000DestDto>();
        config.NewConfig<Wide50SourceDto, Wide50DestDto>();
        config.NewConfig<RecordCtorSourceDto, RecordCtorDestDto>().MapToConstructor(true);
        config.NewConfig<NullableEnumSourceDto, NullableEnumDestDto>();
    }

    internal static void DisableFlattening(TypeAdapterConfig config)
    {
        foreach (var rule in config.Rules)
        {
            rule.Settings.ValueAccessingStrategies.Remove(ValueAccessingStrategy.FlattenMember);
        }

        config.Default.Settings.ValueAccessingStrategies.Remove(ValueAccessingStrategy.FlattenMember);
        config.Default.Settings.Unflattening = false;
    }
}

public static class MapsterBenchmarkConfigFactory
{
    public static TypeAdapterConfig CreateCompiledConfig()
    {
        var config = new TypeAdapterConfig();
        new BenchmarkMapsterRegister().Register(config);
        config.Compile();
        return config;
    }

    public static MapsterMapper.IMapper CreateRuntimeMapper() =>
        new MapsterMapper.Mapper(CreateCompiledConfig());

    public static MapsterMapper.IMapper CreateFlatRuntimeMapper()
    {
        var config = new TypeAdapterConfig();
        BenchmarkMapsterRegister.DisableFlattening(config);
        config.NewConfig<FlatSourceDto, FlatDestDto>();
        config.Compile();
        return new MapsterMapper.Mapper(config);
    }
}
