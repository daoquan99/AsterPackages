using System.Globalization;
using Aster.Mapping;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
services.AddAsterMapping(config =>
{
    config.AddConverter<Money, string>(m =>
        string.Create(CultureInfo.InvariantCulture, $"{m.Amount:0.00} {m.Currency}"));

    config.CreateMap<AddressDto, Address>();
    config.CreateMap<OrderLineDto, OrderLine>();

    config.CreateMap<CreateOrderDto, Order>()
        .ForMember(d => d.CustomerName, o => o.MapFrom(s => s.Name))
        .Ignore(d => d.Id);

    config.CreateMap<Address, AddressResponse>();
    config.CreateMap<OrderLine, OrderLineResponse>();
    config.CreateMap<Order, OrderResponse>();
});

using var provider = services.BuildServiceProvider();
var mapper = provider.GetRequiredService<IMapper>();

var dto = new CreateOrderDto
{
    Name = "Ada Lovelace",
    ShippingAddress = new AddressDto { City = "London", Country = "UK" },
    Lines =
    [
        new OrderLineDto { Sku = "BOOK-01", Quantity = 2, Price = new Money(19.50m, "USD") },
        new OrderLineDto { Sku = "PEN-02", Quantity = 5, Price = new Money(3.25m, "USD") },
    ],
};

var order = mapper.Map<CreateOrderDto, Order>(dto);
order.Id = Guid.NewGuid();

var response = mapper.Map<Order, OrderResponse>(order);

Console.WriteLine($"Order: {response.Id}");
Console.WriteLine($"Customer: {response.CustomerName}");
Console.WriteLine($"Address: {response.ShippingAddress.City}, {response.ShippingAddress.Country}");
Console.WriteLine($"Lines ({response.Lines.Count}):");
foreach (var line in response.Lines)
{
    Console.WriteLine($"  - {line.Sku} x{line.Quantity} ({line.Price})");
}

Console.WriteLine();
Console.WriteLine("Demonstrating startup configuration validation:");
try
{
    var invalidConfig = new MappingConfiguration();
    invalidConfig.CreateMap<CreateOrderDto, Order>();
    _ = invalidConfig.BuildMapper();
}
catch (MappingConfigurationException ex)
{
    Console.WriteLine($"Caught {nameof(MappingConfigurationException)} with {ex.Errors.Count} error(s):");
    foreach (var error in ex.Errors)
    {
        Console.WriteLine($"  * {error}");
    }
}

internal readonly record struct Money(decimal Amount, string Currency);

internal sealed class AddressDto
{
    public string City { get; set; } = string.Empty;
    public string Country { get; set; } = string.Empty;
}

internal sealed class OrderLineDto
{
    public string Sku { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public Money Price { get; set; }
}

internal sealed class CreateOrderDto
{
    public string Name { get; set; } = string.Empty;
    public AddressDto ShippingAddress { get; set; } = new();
    public List<OrderLineDto> Lines { get; set; } = [];
}

internal sealed class Address
{
    public string City { get; set; } = string.Empty;
    public string Country { get; set; } = string.Empty;
}

internal sealed class OrderLine
{
    public string Sku { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public string Price { get; set; } = string.Empty;
}

internal sealed class Order
{
    public Guid Id { get; set; }
    public string CustomerName { get; set; } = string.Empty;
    public Address ShippingAddress { get; set; } = new();
    public List<OrderLine> Lines { get; set; } = [];
}

internal sealed record AddressResponse(string City, string Country);

internal sealed record OrderLineResponse(string Sku, int Quantity, string Price);

internal sealed record OrderResponse(
    Guid Id,
    string CustomerName,
    AddressResponse ShippingAddress,
    IReadOnlyList<OrderLineResponse> Lines);
