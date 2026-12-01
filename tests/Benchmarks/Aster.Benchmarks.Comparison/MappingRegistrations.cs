using Aster.Mapping;
using Riok.Mapperly.Abstractions;

namespace Aster.Benchmarks.Comparison.Mapping;

[GenerateMappings]
public static partial class AsterGeneratedFlatMappings
{
    public static partial FlatDestDto MapFlat(FlatSourceDto source);
}

[GenerateMappings]
public static partial class AsterGeneratedNestedMappings
{
    public static partial NestedAddressDestDto MapAddress(NestedAddressSourceDto source);

    public static partial NestedCustomerDestDto MapCustomer(NestedCustomerSourceDto source);

    public static partial NestedOrderLineDestDto MapLine(NestedOrderLineSourceDto source);

    public static partial NestedOrderDestDto MapNested(NestedOrderSourceDto source);
}

[Mapper(EnumMappingStrategy = EnumMappingStrategy.ByName)]
public partial class MapperlyComparisonMapper
{
    public partial FlatDestDto MapFlat(FlatSourceDto source);

    public partial NestedOrderDestDto MapNested(NestedOrderSourceDto source);
}

internal static class HandWrittenComparisonMapper
{
    public static FlatDestDto MapFlat(FlatSourceDto source) => new()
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

    public static NestedOrderDestDto MapNested(NestedOrderSourceDto source)
    {
        var lines = new List<NestedOrderLineDestDto>(source.Lines.Count);
        foreach (var line in source.Lines)
        {
            lines.Add(new NestedOrderLineDestDto
            {
                LineNumber = line.LineNumber,
                Sku = line.Sku,
                Quantity = line.Quantity,
                UnitPrice = line.UnitPrice,
            });
        }

        return new NestedOrderDestDto
        {
            OrderId = source.OrderId,
            CustomerName = source.CustomerName,
            Status = source.Status switch
            {
                OrderStatus.Pending => OrderStatusDto.Pending,
                OrderStatus.Confirmed => OrderStatusDto.Confirmed,
                OrderStatus.Shipped => OrderStatusDto.Shipped,
                _ => throw new InvalidOperationException($"Unsupported OrderStatus '{source.Status}'."),
            },
            Customer = new NestedCustomerDestDto
            {
                CustomerId = source.Customer.CustomerId,
                Email = source.Customer.Email,
                PrimaryAddress = new NestedAddressDestDto
                {
                    Street = source.Customer.PrimaryAddress.Street,
                    City = source.Customer.PrimaryAddress.City,
                    PostalCode = source.Customer.PrimaryAddress.PostalCode,
                    Country = source.Customer.PrimaryAddress.Country,
                },
            },
            Lines = lines,
        };
    }
}
