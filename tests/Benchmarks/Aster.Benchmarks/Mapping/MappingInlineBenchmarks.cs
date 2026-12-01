using System.Reflection;
using Aster.Mapping;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Mapping;

/// <summary>
/// Nested-map inlining on/off (tech-design-p6-p9 §5.2) on the same nested scenario as <see cref="MappingBenchmarks"/>.
/// The internal switch is set by reflection in <c>[GlobalSetup]</c>, outside the measured region.
/// </summary>
[MemoryDiagnoser]
public class MappingInlineBenchmarks
{
    private IMapper _mapper = null!;
    private MappingBenchmarks.NestedOrderSourceDto _nestedSource = null!;

    [Params(true, false)]
    public bool InlineNestedMaps { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var config = new MappingConfiguration();
        typeof(MappingConfiguration)
            .GetProperty("InlineNestedMaps", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(config, InlineNestedMaps);
        config.CreateMap<MappingBenchmarks.AddressSourceDto, MappingBenchmarks.AddressDestDto>();
        config.CreateMap<MappingBenchmarks.OrderLineSourceDto, MappingBenchmarks.OrderLineDestDto>();
        config.CreateMap<MappingBenchmarks.NestedOrderSourceDto, MappingBenchmarks.NestedOrderDestDto>();
        _mapper = config.BuildMapper();

        var lines = new List<MappingBenchmarks.OrderLineSourceDto>(10);
        for (var i = 0; i < 10; i++)
        {
            lines.Add(new MappingBenchmarks.OrderLineSourceDto { LineNumber = i + 1, Sku = $"SKU-{i + 1:000}", Quantity = i + 2, UnitPrice = 12.50m + i });
        }

        _nestedSource = new MappingBenchmarks.NestedOrderSourceDto
        {
            OrderId = 5001,
            CustomerName = "Grace Hopper",
            ShippingAddress = new MappingBenchmarks.AddressSourceDto { Street = "100 Main St", City = "New York", PostalCode = "10001", Country = "US" },
            Lines = lines,
        };

        var mapped = _mapper.Map<MappingBenchmarks.NestedOrderSourceDto, MappingBenchmarks.NestedOrderDestDto>(_nestedSource);
        if (mapped.Lines.Count != 10 || mapped.ShippingAddress.City != "New York")
        {
            throw new InvalidOperationException("Benchmark setup produced an unexpected mapping result.");
        }
    }

    [Benchmark(Description = "Nested DTO + List (10 items)")]
    public MappingBenchmarks.NestedOrderDestDto MapNestedDtoWithList() =>
        _mapper.Map<MappingBenchmarks.NestedOrderSourceDto, MappingBenchmarks.NestedOrderDestDto>(_nestedSource);
}
