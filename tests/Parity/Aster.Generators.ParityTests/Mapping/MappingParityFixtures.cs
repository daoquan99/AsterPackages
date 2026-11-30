using Aster.Mapping;

namespace Aster.Generators.ParityTests.Mapping;

#pragma warning disable CA1819 // Arrays in fixture DTOs are intentional (collection rules).
#pragma warning disable CA1002 // List<T> in fixture DTOs is intentional (collection rules).
#pragma warning disable CA2227 // Settable collections are intentional (collection rules).

public enum PStatus
{
    Draft,
    Active,
    Closed,
}

public enum PStatusDto
{
    Closed,
    Active,
    Draft,
    Archived,
}

public sealed class PAddress
{
    public string City { get; set; } = string.Empty;
    public int? Zip { get; set; }
}

public sealed class PAddressDto
{
    public string City { get; set; } = string.Empty;
    public int Zip { get; set; }
}

public sealed class PLine
{
    public string Sku { get; set; } = string.Empty;
    public int Quantity { get; set; }
    public PStatus Status { get; set; }
}

public sealed class PLineDto
{
    public string Sku { get; set; } = string.Empty;
    public long Quantity { get; set; }
    public string Status { get; set; } = string.Empty;
}

public struct PPoint
{
    public int X { get; set; }
    public int Y { get; set; }
}

public struct PPointDto
{
    public double X { get; set; }
    public double Y { get; set; }
}

public sealed class POrder
{
    public int Id { get; set; }
    public string Name { get; set; } = string.Empty;
    public PStatus Status { get; set; }
    public string StatusName { get; set; } = "Draft";
    public PAddress? Address { get; set; }
    public PPoint Location { get; set; }
    public PPoint? MaybeLocation { get; set; }
    public List<PLine> Lines { get; set; } = [];
    public PLine[]? Extra { get; set; }
    public IEnumerable<int> Numbers { get; set; } = [];
    public List<int?> NullableNumbers { get; set; } = [];
    public List<List<int>> Matrix { get; set; } = [];
    public string Internal { get; set; } = string.Empty;
}

public sealed class POrderDto
{
    public long Id { get; set; }
    public string CustomerName { get; set; } = string.Empty;
    public PStatusDto Status { get; set; }
    public PStatus StatusName { get; set; }
    public PAddressDto? Address { get; set; }
    public PPointDto Location { get; set; }
    public PPointDto? MaybeLocation { get; set; }
    public IReadOnlyList<PLineDto> Lines { get; set; } = [];
    public PLineDto[]? Extra { get; set; }
    public long[] Numbers { get; set; } = [];
    public IList<int> NullableNumbers { get; set; } = [];
    public IEnumerable<IReadOnlyList<long>> Matrix { get; set; } = [];
    public string Internal { get; set; } = "kept";
}

public sealed record POrderSummary(long Id, string Name, int Count = 7)
{
    public string? StatusName { get; init; }
}

public sealed class PNode
{
    public string Name { get; set; } = string.Empty;
    public PNode? Next { get; set; }
}

public sealed class PNodeDto
{
    public string Name { get; set; } = string.Empty;
    public PNodeDto? Next { get; set; }
}

public sealed class PHolder
{
    public PLine? Line { get; set; }
    public List<PLine> Lines { get; set; } = [];
}

public sealed class PHolderDto
{
    public PLineDto? Line { get; set; }
    public List<PLineDto> Lines { get; set; } = [];
}

[GenerateMappings]
public static partial class ParityMappings
{
    [MapMember(nameof(POrder.Name), nameof(POrderDto.CustomerName))]
    [IgnoreMember(nameof(POrderDto.Internal))]
    public static partial POrderDto ToDto(POrder source);

    [MapMember(nameof(POrder.Name), nameof(POrderDto.CustomerName))]
    [IgnoreMember(nameof(POrderDto.Internal))]
    public static partial void ToDto(POrder source, POrderDto destination);

    public static partial PAddressDto ToDto(PAddress source);

    public static partial PLineDto ToDto(PLine source);

    public static partial PPointDto ToDto(PPoint source);

    [IgnoreMember(nameof(POrderSummary.Count))]
    public static partial POrderSummary ToSummary(POrder source);
}

[GenerateMappings(MaxDepth = 3)]
public static partial class NodeMappings
{
    public static partial PNodeDto ToDto(PNode source);
}

/// <summary>Only the leaf is generated; <see cref="PHolder"/> is mapped by the runtime (generated nested in runtime).</summary>
[GenerateMappings]
public static partial class LeafOnlyMappings
{
    public static partial PLineDto ToDto(PLine source);
}

#pragma warning restore CA2227
#pragma warning restore CA1002
#pragma warning restore CA1819
