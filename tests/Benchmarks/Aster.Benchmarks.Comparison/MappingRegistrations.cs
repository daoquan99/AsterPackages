using Aster.Benchmarks.MappingModels;
using Aster.Mapping;
using Riok.Mapperly.Abstractions;

namespace Aster.Benchmarks.Comparison.Mapping;

[GenerateMappings]
public static partial class AsterGeneratedFlatMappings
{
    public static partial FlatDestDto MapFlat(FlatSourceDto source);

    public static partial void MapFlatInto(FlatSourceDto source, FlatDestDto destination);
}

[GenerateMappings]
public static partial class AsterGeneratedNestedMappings
{
    public static partial NestedAddressDestDto MapAddress(NestedAddressSourceDto source);

    public static partial NestedCustomerDestDto MapCustomer(NestedCustomerSourceDto source);

    public static partial NestedOrderLineDestDto MapLine(NestedOrderLineSourceDto source);

    public static partial NestedOrderDestDto MapNested(NestedOrderSourceDto source);
}

[GenerateMappings]
public static partial class AsterGeneratedCollection1000Mappings
{
    public static partial CollectionItemDestDto MapCollectionItem(CollectionItemSourceDto source);

    public static partial Collection1000DestDto MapCollection1000(Collection1000SourceDto source);
}

[GenerateMappings]
public static partial class AsterGeneratedWide50Mappings
{
    public static partial Wide50DestDto MapWide50(Wide50SourceDto source);
}

[GenerateMappings]
public static partial class AsterGeneratedRecordCtorMappings
{
    public static partial RecordCtorDestDto MapRecordCtor(RecordCtorSourceDto source);
}

[GenerateMappings]
public static partial class AsterGeneratedNullableEnumMappings
{
    public static partial NullableEnumDestDto MapNullableEnum(NullableEnumSourceDto source);
}

[Mapper(EnumMappingStrategy = EnumMappingStrategy.ByName)]
public partial class MapperlyComparisonMapper
{
    public partial FlatDestDto MapFlat(FlatSourceDto source);

    public partial void MapFlatInto(FlatSourceDto source, [MappingTarget] FlatDestDto destination);

    public partial NestedOrderDestDto MapNested(NestedOrderSourceDto source);

    public partial Collection1000DestDto MapCollection1000(Collection1000SourceDto source);

    public partial Wide50DestDto MapWide50(Wide50SourceDto source);

    public partial RecordCtorDestDto MapRecordCtor(RecordCtorSourceDto source);

    public partial NullableEnumDestDto MapNullableEnum(NullableEnumSourceDto source);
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

    public static FlatDestDto MapFlatInto(FlatSourceDto source, FlatDestDto destination)
    {
        destination.Id = source.Id;
        destination.Code = source.Code;
        destination.FirstName = source.FirstName;
        destination.LastName = source.LastName;
        destination.Email = source.Email;
        destination.Age = source.Age;
        destination.Score = source.Score;
        destination.Total = source.Total;
        destination.IsActive = source.IsActive;
        destination.CreatedAtUtc = source.CreatedAtUtc;
        return destination;
    }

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
            Status = MapOrderStatus(source.Status),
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

    public static Collection1000DestDto MapCollection1000(Collection1000SourceDto source)
    {
        var items = new List<CollectionItemDestDto>(source.Items.Count);
        foreach (var item in source.Items)
        {
            items.Add(new CollectionItemDestDto
            {
                Id = item.Id,
                Code = item.Code,
                Name = item.Name,
                Price = item.Price,
                IsAvailable = item.IsAvailable,
            });
        }

        return new Collection1000DestDto { Items = items };
    }

    public static Wide50DestDto MapWide50(Wide50SourceDto source) => new()
    {
        Int01 = source.Int01,
        Int02 = source.Int02,
        Int03 = source.Int03,
        Int04 = source.Int04,
        Int05 = source.Int05,
        Int06 = source.Int06,
        Int07 = source.Int07,
        Long01 = source.Long01,
        Long02 = source.Long02,
        Long03 = source.Long03,
        Long04 = source.Long04,
        Long05 = source.Long05,
        Long06 = source.Long06,
        Long07 = source.Long07,
        Text01 = source.Text01,
        Text02 = source.Text02,
        Text03 = source.Text03,
        Text04 = source.Text04,
        Text05 = source.Text05,
        Text06 = source.Text06,
        Text07 = source.Text07,
        Amount01 = source.Amount01,
        Amount02 = source.Amount02,
        Amount03 = source.Amount03,
        Amount04 = source.Amount04,
        Amount05 = source.Amount05,
        Amount06 = source.Amount06,
        Timestamp01 = source.Timestamp01,
        Timestamp02 = source.Timestamp02,
        Timestamp03 = source.Timestamp03,
        Timestamp04 = source.Timestamp04,
        Timestamp05 = source.Timestamp05,
        Timestamp06 = source.Timestamp06,
        Key01 = source.Key01,
        Key02 = source.Key02,
        Key03 = source.Key03,
        Key04 = source.Key04,
        Key05 = source.Key05,
        Key06 = source.Key06,
        Flag01 = source.Flag01,
        Flag02 = source.Flag02,
        Flag03 = source.Flag03,
        Flag04 = source.Flag04,
        Flag05 = source.Flag05,
        Flag06 = source.Flag06,
        Ratio01 = source.Ratio01,
        Ratio02 = source.Ratio02,
        Ratio03 = source.Ratio03,
        Ratio04 = source.Ratio04,
        Ratio05 = source.Ratio05,
    };

    public static RecordCtorDestDto MapRecordCtor(RecordCtorSourceDto source) => new(
        source.Id,
        source.Code,
        source.Title,
        source.Amount,
        source.IsEnabled,
        source.CreatedAtUtc);

    public static NullableEnumDestDto MapNullableEnum(NullableEnumSourceDto source) => new()
    {
        NonNullInt = source.NonNullInt,
        NullInt = source.NullInt,
        NonNullLong = source.NonNullLong,
        NullLong = source.NullLong,
        StatusText = MapOrderStatusToString(source.StatusText),
        ParsedStatus = ParseOrderStatus(source.ParsedStatus),
        MappedStatus = MapOrderStatus(source.MappedStatus),
        NullableMappedStatus = source.NullableMappedStatus.HasValue ? MapOrderStatus(source.NullableMappedStatus.Value) : null,
        NullMappedStatus = source.NullMappedStatus.HasValue ? MapOrderStatus(source.NullMappedStatus.Value) : null,
    };

    private static OrderStatusDto MapOrderStatus(OrderStatus status) => status switch
    {
        OrderStatus.Pending => OrderStatusDto.Pending,
        OrderStatus.Confirmed => OrderStatusDto.Confirmed,
        OrderStatus.Shipped => OrderStatusDto.Shipped,
        _ => throw new InvalidOperationException($"Unsupported OrderStatus '{status}'."),
    };

    private static string MapOrderStatusToString(OrderStatus status) => status switch
    {
        OrderStatus.Pending => nameof(OrderStatus.Pending),
        OrderStatus.Confirmed => nameof(OrderStatus.Confirmed),
        OrderStatus.Shipped => nameof(OrderStatus.Shipped),
        _ => throw new InvalidOperationException($"Unsupported OrderStatus '{status}'."),
    };

    private static OrderStatus ParseOrderStatus(string value) => value switch
    {
        nameof(OrderStatus.Pending) => OrderStatus.Pending,
        nameof(OrderStatus.Confirmed) => OrderStatus.Confirmed,
        nameof(OrderStatus.Shipped) => OrderStatus.Shipped,
        _ => throw new InvalidOperationException($"Unsupported OrderStatus text '{value}'."),
    };
}
