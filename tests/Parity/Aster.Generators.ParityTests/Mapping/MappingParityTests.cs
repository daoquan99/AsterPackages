using System.Text.Json;
using Aster.Mapping;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Generators.ParityTests.Mapping;

/// <summary>
/// Runtime (<c>CreateMap</c>) vs generated (<c>[GenerateMappings]</c>, built by the real compiler) parity
/// (test-plan-p6-p9 §5.4): deep-equal results, identical exception type + message.
/// </summary>
public sealed class MappingParityTests
{
    private static IMapper Runtime(int maxDepth = 64, bool inline = true)
    {
        var config = new MappingConfiguration { MaxDepth = maxDepth, InlineNestedMaps = inline };
        config.CreateMap<PAddress, PAddressDto>();
        config.CreateMap<PLine, PLineDto>();
        config.CreateMap<PPoint, PPointDto>();
        config.CreateMap<POrder, POrderDto>()
            .ForMember(d => d.CustomerName, o => o.MapFrom(s => s.Name))
            .Ignore(d => d.Internal);
        config.CreateMap<POrder, POrderSummary>().Ignore(d => d.Count);
        config.CreateMap<PNode, PNodeDto>();
        return config.BuildMapper();
    }

    private static IMapper Generated(int maxDepth = 64)
    {
        var config = new MappingConfiguration { MaxDepth = maxDepth };
        ParityMappings.RegisterAsterMappings(config);
        NodeMappings.RegisterAsterMappings(config);
        return config.BuildMapper();
    }

    private static POrder Order() => new()
    {
        Id = 42,
        Name = "Ada",
        Status = PStatus.Active,
        StatusName = "Closed",
        Address = new PAddress { City = "Berlin", Zip = 10115 },
        Location = new PPoint { X = 1, Y = 2 },
        MaybeLocation = new PPoint { X = 3, Y = 4 },
        Lines = [new PLine { Sku = "a", Quantity = 1, Status = PStatus.Draft }, new PLine { Sku = "b", Quantity = 2 }],
        Extra = [new PLine { Sku = "c", Quantity = 3, Status = PStatus.Closed }],
        Numbers = Enumerable.Range(1, 3),
        NullableNumbers = [1, 2],
        Matrix = [[1, 2], [3]],
    };

    private static (object? Value, Exception? Error) Capture(Func<object?> action)
    {
        try
        {
            return (action(), null);
        }
        catch (Exception ex)
        {
            return (null, ex);
        }
    }

    private static void AssertParity(Func<IMapper, object?> act, Func<object?>? direct = null)
    {
        var runtimeInline = Capture(() => act(Runtime()));
        var runtimeSlot = Capture(() => act(Runtime(inline: false)));
        var generated = Capture(() => act(Generated()));
        var outcomes = new List<(object? Value, Exception? Error)> { runtimeSlot, generated };
        if (direct is not null)
        {
            outcomes.Add(Capture(direct));
        }

        foreach (var other in outcomes)
        {
            Assert.Equal(runtimeInline.Error?.GetType(), other.Error?.GetType());
            Assert.Equal(runtimeInline.Error?.Message, other.Error?.Message);
            Assert.Equal(JsonSerializer.Serialize(runtimeInline.Value), JsonSerializer.Serialize(other.Value));
        }
    }

    [Fact]
    public void Parity_FullGraph_DeepEqual()
    {
        var order = Order();
        AssertParity(m => m.Map<POrder, POrderDto>(order), () => ParityMappings.ToDto(order));
        AssertParity(m => m.Map<POrderDto>(order));
        AssertParity(m => m.Map<POrder, POrderSummary>(order), () => ParityMappings.ToSummary(order));
    }

    [Fact]
    public void Parity_MapInto_CtorOnlyMembersAndExisting()
    {
        var order = Order();
        AssertParity(
            m => m.Map(order, new POrderDto { Internal = "keep" }),
            () =>
            {
                var destination = new POrderDto { Internal = "keep" };
                ParityMappings.ToDto(order, destination);
                return destination;
            });
    }

    [Fact]
    public void Parity_NullToNonNullable_SameException()
    {
        var order = Order();
        order.Address!.Zip = null;
        AssertParity(m => m.Map<POrder, POrderDto>(order), () => ParityMappings.ToDto(order));

        var nullable = Order();
        nullable.NullableNumbers = [1, null];
        AssertParity(m => m.Map<POrder, POrderDto>(nullable), () => ParityMappings.ToDto(nullable));
    }

    [Fact]
    public void Parity_UndefinedEnum_SameException()
    {
        var order = Order();
        order.Status = (PStatus)42;
        AssertParity(m => m.Map<POrder, POrderDto>(order), () => ParityMappings.ToDto(order));

        var line = Order();
        line.Lines[0].Status = (PStatus)77;
        AssertParity(m => m.Map<POrder, POrderDto>(line), () => ParityMappings.ToDto(line));
    }

    [Theory]
    [InlineData("closed")]
    [InlineData("")]
    [InlineData(null)]
    [InlineData("Nope")]
    public void Parity_InvalidEnumName_SameException(string? name)
    {
        var order = Order();
        order.StatusName = name!;
        AssertParity(m => m.Map<POrder, POrderDto>(order), () => ParityMappings.ToDto(order));
    }

    [Fact]
    public void Parity_NullsAndEmptyCollections()
    {
        var order = Order();
        order.Address = null;
        order.Extra = null;
        order.MaybeLocation = null;
        order.Lines = [];
        AssertParity(m => m.Map<POrder, POrderDto>(order), () => ParityMappings.ToDto(order));
    }

    [Fact]
    public void Parity_CycleAndDepth_SameException()
    {
        var a = new PNode { Name = "a" };
        a.Next = new PNode { Name = "b", Next = a };
        AssertParity(m => m.Map<PNode, PNodeDto>(a));

        var chain = new PNode { Name = "0", Next = new PNode { Name = "1", Next = new PNode { Name = "2" } } };
        AssertParity(m => m.Map<PNode, PNodeDto>(chain));
    }

    [Fact]
    public void GeneratedMap_MaxDepth_IMapperUsesConfiguration_DirectUsesAttribute()
    {
        // Depth 4 chain: NodeMappings has MaxDepth = 3, the configurations below use 64 and 2.
        var chain = new PNode { Name = "0", Next = new PNode { Name = "1", Next = new PNode { Name = "2", Next = new PNode { Name = "3", Next = new PNode { Name = "4" } } } } };

        var direct = Assert.Throws<MappingException>(() => NodeMappings.ToDto(chain));
        Assert.Equal($"Maximum mapping depth (3) exceeded while mapping from '{typeof(PNode).FullName}' to '{typeof(PNodeDto).FullName}'.", direct.Message);

        Assert.Equal("4", Generated(64).Map<PNode, PNodeDto>(chain).Next!.Next!.Next!.Next!.Name);

        var viaMapper = Assert.Throws<MappingException>(() => Generated(2).Map<PNode, PNodeDto>(chain));
        var runtime = Assert.Throws<MappingException>(() => Runtime(2).Map<PNode, PNodeDto>(chain));
        Assert.Equal(runtime.Message, viaMapper.Message);
        Assert.Contains("(2)", viaMapper.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Parity_GeneratedNestedInRuntimeMap()
    {
        var holder = new PHolder
        {
            Line = new PLine { Sku = "x", Quantity = 5, Status = PStatus.Active },
            Lines = [new PLine { Sku = "y", Quantity = 6 }],
        };

        var mixedConfig = new MappingConfiguration();
        LeafOnlyMappings.RegisterAsterMappings(mixedConfig);
        mixedConfig.CreateMap<PHolder, PHolderDto>();
        var mixed = mixedConfig.BuildMapper().Map<PHolder, PHolderDto>(holder);

        var runtimeConfig = new MappingConfiguration();
        runtimeConfig.CreateMap<PLine, PLineDto>();
        runtimeConfig.CreateMap<PHolder, PHolderDto>();
        var runtime = runtimeConfig.BuildMapper().Map<PHolder, PHolderDto>(holder);

        Assert.Equal(JsonSerializer.Serialize(runtime), JsonSerializer.Serialize(mixed));

        holder.Line.Status = (PStatus)9;
        var mixedError = Assert.Throws<MappingException>(() => BuildMixed().Map<PHolder, PHolderDto>(holder));
        var runtimeError = Assert.Throws<MappingException>(() => BuildRuntimeOnly().Map<PHolder, PHolderDto>(holder));
        Assert.Equal(runtimeError.Message, mixedError.Message);

        static IMapper BuildMixed()
        {
            var c = new MappingConfiguration();
            LeafOnlyMappings.RegisterAsterMappings(c);
            c.CreateMap<PHolder, PHolderDto>();
            return c.BuildMapper();
        }

        static IMapper BuildRuntimeOnly()
        {
            var c = new MappingConfiguration();
            c.CreateMap<PLine, PLineDto>();
            c.CreateMap<PHolder, PHolderDto>();
            return c.BuildMapper();
        }
    }

    [Fact]
    public void Generated_ViaDependencyInjection()
    {
        using var provider = new ServiceCollection()
            .AddAsterMapping(ParityMappings.RegisterAsterMappings)
            .BuildServiceProvider();
        var mapper = provider.GetRequiredService<IMapper>();
        Assert.Equal("Ada", mapper.Map<POrder, POrderDto>(Order()).CustomerName);
    }

    [Fact]
    public void GeneratedAndRuntimeDuplicate_ConfigError()
    {
        var config = new MappingConfiguration();
        ParityMappings.RegisterAsterMappings(config);
        config.CreateMap<PLine, PLineDto>();
        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.StartsWith("Duplicate mapping registered for", StringComparison.Ordinal));
    }
}
