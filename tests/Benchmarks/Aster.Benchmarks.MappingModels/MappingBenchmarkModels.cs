namespace Aster.Benchmarks.MappingModels;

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

public sealed class CollectionItemSourceDto
{
    public int Id { get; set; }
    public string Code { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public decimal Price { get; set; }
    public bool IsAvailable { get; set; }
}

public sealed class CollectionItemDestDto
{
    public long Id { get; set; }
    public string Code { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public decimal Price { get; set; }
    public bool IsAvailable { get; set; }
}

public sealed class Collection1000SourceDto
{
    public List<CollectionItemSourceDto> Items { get; set; } = [];
}

public sealed class Collection1000DestDto
{
    public List<CollectionItemDestDto> Items { get; set; } = [];
}

public sealed class Wide50SourceDto
{
    public int Int01 { get; set; }
    public int Int02 { get; set; }
    public int Int03 { get; set; }
    public int Int04 { get; set; }
    public int Int05 { get; set; }
    public int Int06 { get; set; }
    public int Int07 { get; set; }

    public long Long01 { get; set; }
    public long Long02 { get; set; }
    public long Long03 { get; set; }
    public long Long04 { get; set; }
    public long Long05 { get; set; }
    public long Long06 { get; set; }
    public long Long07 { get; set; }

    public string Text01 { get; set; } = string.Empty;
    public string Text02 { get; set; } = string.Empty;
    public string Text03 { get; set; } = string.Empty;
    public string Text04 { get; set; } = string.Empty;
    public string Text05 { get; set; } = string.Empty;
    public string Text06 { get; set; } = string.Empty;
    public string Text07 { get; set; } = string.Empty;

    public decimal Amount01 { get; set; }
    public decimal Amount02 { get; set; }
    public decimal Amount03 { get; set; }
    public decimal Amount04 { get; set; }
    public decimal Amount05 { get; set; }
    public decimal Amount06 { get; set; }

    public DateTime Timestamp01 { get; set; }
    public DateTime Timestamp02 { get; set; }
    public DateTime Timestamp03 { get; set; }
    public DateTime Timestamp04 { get; set; }
    public DateTime Timestamp05 { get; set; }
    public DateTime Timestamp06 { get; set; }

    public Guid Key01 { get; set; }
    public Guid Key02 { get; set; }
    public Guid Key03 { get; set; }
    public Guid Key04 { get; set; }
    public Guid Key05 { get; set; }
    public Guid Key06 { get; set; }

    public bool Flag01 { get; set; }
    public bool Flag02 { get; set; }
    public bool Flag03 { get; set; }
    public bool Flag04 { get; set; }
    public bool Flag05 { get; set; }
    public bool Flag06 { get; set; }

    public double Ratio01 { get; set; }
    public double Ratio02 { get; set; }
    public double Ratio03 { get; set; }
    public double Ratio04 { get; set; }
    public double Ratio05 { get; set; }
}

public sealed class Wide50DestDto
{
    public int Int01 { get; set; }
    public int Int02 { get; set; }
    public int Int03 { get; set; }
    public int Int04 { get; set; }
    public int Int05 { get; set; }
    public int Int06 { get; set; }
    public int Int07 { get; set; }

    public long Long01 { get; set; }
    public long Long02 { get; set; }
    public long Long03 { get; set; }
    public long Long04 { get; set; }
    public long Long05 { get; set; }
    public long Long06 { get; set; }
    public long Long07 { get; set; }

    public string Text01 { get; set; } = string.Empty;
    public string Text02 { get; set; } = string.Empty;
    public string Text03 { get; set; } = string.Empty;
    public string Text04 { get; set; } = string.Empty;
    public string Text05 { get; set; } = string.Empty;
    public string Text06 { get; set; } = string.Empty;
    public string Text07 { get; set; } = string.Empty;

    public decimal Amount01 { get; set; }
    public decimal Amount02 { get; set; }
    public decimal Amount03 { get; set; }
    public decimal Amount04 { get; set; }
    public decimal Amount05 { get; set; }
    public decimal Amount06 { get; set; }

    public DateTime Timestamp01 { get; set; }
    public DateTime Timestamp02 { get; set; }
    public DateTime Timestamp03 { get; set; }
    public DateTime Timestamp04 { get; set; }
    public DateTime Timestamp05 { get; set; }
    public DateTime Timestamp06 { get; set; }

    public Guid Key01 { get; set; }
    public Guid Key02 { get; set; }
    public Guid Key03 { get; set; }
    public Guid Key04 { get; set; }
    public Guid Key05 { get; set; }
    public Guid Key06 { get; set; }

    public bool Flag01 { get; set; }
    public bool Flag02 { get; set; }
    public bool Flag03 { get; set; }
    public bool Flag04 { get; set; }
    public bool Flag05 { get; set; }
    public bool Flag06 { get; set; }

    public double Ratio01 { get; set; }
    public double Ratio02 { get; set; }
    public double Ratio03 { get; set; }
    public double Ratio04 { get; set; }
    public double Ratio05 { get; set; }
}

public sealed class RecordCtorSourceDto
{
    public int Id { get; set; }
    public string Code { get; set; } = string.Empty;
    public string Title { get; set; } = string.Empty;
    public decimal Amount { get; set; }
    public bool IsEnabled { get; set; }
    public DateTimeOffset CreatedAtUtc { get; set; }
}

public sealed record RecordCtorDestDto(
    long Id,
    string Code,
    string Title,
    decimal Amount,
    bool IsEnabled,
    DateTimeOffset CreatedAtUtc);

public sealed class NullableEnumSourceDto
{
    public int? NonNullInt { get; set; }
    public int? NullInt { get; set; }
    public long? NonNullLong { get; set; }
    public long? NullLong { get; set; }
    public OrderStatus StatusText { get; set; }
    public string ParsedStatus { get; set; } = string.Empty;
    public OrderStatus MappedStatus { get; set; }
    public OrderStatus? NullableMappedStatus { get; set; }
    public OrderStatus? NullMappedStatus { get; set; }
}

public sealed class NullableEnumDestDto
{
    public int? NonNullInt { get; set; }
    public int? NullInt { get; set; }
    public long? NonNullLong { get; set; }
    public long? NullLong { get; set; }
    public string StatusText { get; set; } = string.Empty;
    public OrderStatus ParsedStatus { get; set; }
    public OrderStatusDto MappedStatus { get; set; }
    public OrderStatusDto? NullableMappedStatus { get; set; }
    public OrderStatusDto? NullMappedStatus { get; set; }
}

#pragma warning restore CA2227
