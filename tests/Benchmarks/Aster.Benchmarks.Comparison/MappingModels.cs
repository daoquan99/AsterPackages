namespace Aster.Benchmarks.Comparison.Mapping;

#pragma warning disable CA2227 // Collection properties with public setters are intentional for mapper compatibility parity.

public enum OrderStatus
{
    Pending = 0,
    Confirmed = 1,
    Shipped = 2,
}

public enum OrderStatusDto
{
    Shipped = 0,
    Confirmed = 1,
    Pending = 2,
}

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

public sealed class NestedAddressSourceDto
{
    public string Street { get; set; } = string.Empty;
    public string City { get; set; } = string.Empty;
    public string PostalCode { get; set; } = string.Empty;
    public string Country { get; set; } = string.Empty;
}

public sealed class NestedAddressDestDto
{
    public string Street { get; set; } = string.Empty;
    public string City { get; set; } = string.Empty;
    public string PostalCode { get; set; } = string.Empty;
    public string Country { get; set; } = string.Empty;
}

public sealed class NestedCustomerSourceDto
{
    public int CustomerId { get; set; }
    public string Email { get; set; } = string.Empty;
    public NestedAddressSourceDto PrimaryAddress { get; set; } = new();
}

public sealed class NestedCustomerDestDto
{
    public long CustomerId { get; set; }
    public string Email { get; set; } = string.Empty;
    public NestedAddressDestDto PrimaryAddress { get; set; } = new();
}

public sealed class NestedOrderLineSourceDto
{
    public int LineNumber { get; set; }
    public string Sku { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
}

public sealed class NestedOrderLineDestDto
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
    public OrderStatus Status { get; set; }
    public NestedCustomerSourceDto Customer { get; set; } = new();
    public List<NestedOrderLineSourceDto> Lines { get; set; } = [];
}

public sealed class NestedOrderDestDto
{
    public long OrderId { get; set; }
    public string CustomerName { get; set; } = string.Empty;
    public OrderStatusDto Status { get; set; }
    public NestedCustomerDestDto Customer { get; set; } = new();
    public List<NestedOrderLineDestDto> Lines { get; set; } = [];
}

internal static class MappingFixtureData
{
    public static FlatSourceDto CreateFlatSource() => new()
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

    public static NestedOrderSourceDto CreateNestedSource()
    {
        var lines = new List<NestedOrderLineSourceDto>(10);
        for (var i = 0; i < 10; i++)
        {
            lines.Add(new NestedOrderLineSourceDto
            {
                LineNumber = i + 1,
                Sku = $"SKU-{i + 1:000}",
                Quantity = i + 2,
                UnitPrice = 12.50m + i,
            });
        }

        return new NestedOrderSourceDto
        {
            OrderId = 5001,
            CustomerName = "Grace Hopper",
            Status = OrderStatus.Confirmed,
            Customer = new NestedCustomerSourceDto
            {
                CustomerId = 9001,
                Email = "grace@example.com",
                PrimaryAddress = new NestedAddressSourceDto
                {
                    Street = "100 Main St",
                    City = "New York",
                    PostalCode = "10001",
                    Country = "US",
                },
            },
            Lines = lines,
        };
    }
}

#pragma warning restore CA2227
