using Aster.Mapping;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Mapping;

[MemoryDiagnoser]
public class MappingBenchmarks
{
    private IMapper _mapper = null!;
    private FlatSourceDto _flatSource = null!;
    private NestedOrderSourceDto _nestedSource = null!;

    [GlobalSetup]
    public void Setup()
    {
        var config = new MappingConfiguration();
        config.CreateMap<FlatSourceDto, FlatDestDto>();
        config.CreateMap<AddressSourceDto, AddressDestDto>();
        config.CreateMap<OrderLineSourceDto, OrderLineDestDto>();
        config.CreateMap<NestedOrderSourceDto, NestedOrderDestDto>();

        _mapper = config.BuildMapper();

        _flatSource = new FlatSourceDto
        {
            Id = 1001,
            Code = "ORD-1001",
            FirstName = "Ada",
            LastName = "Lovelace",
            Email = "ada@example.com",
            Age = 36,
            Score = 98.5,
            Total = 1234.56m,
            IsActive = true,
            CreatedAtUtc = new DateTimeOffset(2026, 11, 29, 0, 0, 0, TimeSpan.Zero),
        };

        var lines = new List<OrderLineSourceDto>(10);
        for (var i = 0; i < 10; i++)
        {
            lines.Add(new OrderLineSourceDto
            {
                LineNumber = i + 1,
                Sku = $"SKU-{i + 1:000}",
                Quantity = i + 2,
                UnitPrice = 12.50m + i,
            });
        }

        _nestedSource = new NestedOrderSourceDto
        {
            OrderId = 5001,
            CustomerName = "Grace Hopper",
            ShippingAddress = new AddressSourceDto
            {
                Street = "100 Main St",
                City = "New York",
                PostalCode = "10001",
                Country = "US",
            },
            Lines = lines,
        };
    }

    [Benchmark(Description = "Flat DTO (10 properties)")]
    public FlatDestDto MapFlatDto() => _mapper.Map<FlatSourceDto, FlatDestDto>(_flatSource);

    [Benchmark(Description = "Nested DTO + List (10 items)")]
    public NestedOrderDestDto MapNestedDtoWithList() =>
        _mapper.Map<NestedOrderSourceDto, NestedOrderDestDto>(_nestedSource);

    public sealed class FlatSourceDto
    {
        public int Id { get; set; }
        public string Code { get; set; } = string.Empty;
        public string FirstName { get; set; } = string.Empty;
        public string LastName { get; set; } = string.Empty;
        public string Email { get; set; } = string.Empty;
        public int Age { get; set; }
        public double Score { get; set; }
        public decimal Total { get; set; }
        public bool IsActive { get; set; }
        public DateTimeOffset CreatedAtUtc { get; set; }
    }

    public sealed class FlatDestDto
    {
        public long Id { get; set; }
        public string Code { get; set; } = string.Empty;
        public string FirstName { get; set; } = string.Empty;
        public string LastName { get; set; } = string.Empty;
        public string Email { get; set; } = string.Empty;
        public int Age { get; set; }
        public double Score { get; set; }
        public decimal Total { get; set; }
        public bool IsActive { get; set; }
        public DateTimeOffset CreatedAtUtc { get; set; }
    }

    public sealed class AddressSourceDto
    {
        public string Street { get; set; } = string.Empty;
        public string City { get; set; } = string.Empty;
        public string PostalCode { get; set; } = string.Empty;
        public string Country { get; set; } = string.Empty;
    }

    public sealed class AddressDestDto
    {
        public string Street { get; set; } = string.Empty;
        public string City { get; set; } = string.Empty;
        public string PostalCode { get; set; } = string.Empty;
        public string Country { get; set; } = string.Empty;
    }

    public sealed class OrderLineSourceDto
    {
        public int LineNumber { get; set; }
        public string Sku { get; set; } = string.Empty;
        public int Quantity { get; set; }
        public decimal UnitPrice { get; set; }
    }

    public sealed class OrderLineDestDto
    {
        public int LineNumber { get; set; }
        public string Sku { get; set; } = string.Empty;
        public int Quantity { get; set; }
        public decimal UnitPrice { get; set; }
    }

    public sealed class NestedOrderSourceDto
    {
        public int OrderId { get; set; }
        public string CustomerName { get; set; } = string.Empty;
        public AddressSourceDto ShippingAddress { get; set; } = new();
        public List<OrderLineSourceDto> Lines { get; set; } = [];
    }

    public sealed class NestedOrderDestDto
    {
        public int OrderId { get; set; }
        public string CustomerName { get; set; } = string.Empty;
        public AddressDestDto ShippingAddress { get; set; } = new();
        public List<OrderLineDestDto> Lines { get; set; } = [];
    }
}
