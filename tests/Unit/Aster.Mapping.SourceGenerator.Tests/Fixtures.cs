namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>C# inputs for snapshot, diagnostic and compile tests.</summary>
internal static class Fixtures
{
    /// <summary><see cref="AllRules"/> without C# 11 <c>required</c>, so it compiles at LangVersion 10.</summary>
    public static string AllRulesCSharp10 =>
        AllRules.Replace("public required string Code { get; init; }", "public string Code { get; init; } = \"\";", StringComparison.Ordinal);

    /// <summary>Covers every rule of tech-design.md §3.4/§8.2 at least once (test-plan-p6-p9 §5.3).</summary>
    public const string AllRules = """
        using System.Collections.Generic;
        using Aster.Mapping;

        namespace Shop
        {
            public enum Status { Draft, Active, Closed }
            public enum StatusDto { Closed, Active, Draft, Archived }

            public sealed class Line
            {
                public string Sku { get; set; } = "";
                public int Quantity { get; set; }
            }

            public sealed class LineDto
            {
                public string Sku { get; set; } = "";
                public long Quantity { get; set; }
            }

            public struct Point
            {
                public int X { get; set; }
                public int Y { get; set; }
            }

            public struct PointDto
            {
                public double X { get; set; }
                public double Y { get; set; }
            }

            public sealed class Order
            {
                public int Id { get; set; }
                public string Name { get; set; } = "";
                public string? Notes { get; set; }
                public Status Status { get; set; }
                public Status StatusText { get; set; }
                public string Parsed { get; set; } = "Active";
                public int? MaybeCount { get; set; }
                public int Count { get; set; }
                public decimal? Price { get; set; }
                public Point Location { get; set; }
                public Point? MaybeLocation { get; set; }
                public Line? Primary { get; set; }
                public List<Line> Lines { get; set; } = new();
                public Line[] ArrayLines { get; set; } = new Line[0];
                public IEnumerable<int> Numbers { get; set; } = new List<int>();
                public List<int?> NullableNumbers { get; set; } = new();
                public List<List<int>> Matrix { get; set; } = new();
                public IReadOnlyCollection<string> Tags { get; set; } = new List<string>();
                public IList<Status> Statuses { get; set; } = new List<Status>();
                public string Internal { get; set; } = "";
                public string Code { get; set; } = "";
            }

            public sealed class OrderDto
            {
                public long Id { get; set; }
                public string CustomerName { get; set; } = "";
                public string? Notes { get; set; }
                public StatusDto Status { get; set; }
                public string StatusText { get; set; } = "";
                public Status Parsed { get; set; }
                public int MaybeCount { get; set; }
                public int? Count { get; set; }
                public decimal? Price { get; set; }
                public PointDto Location { get; set; }
                public PointDto? MaybeLocation { get; set; }
                public LineDto? Primary { get; set; }
                public List<LineDto> Lines { get; set; } = new();
                public LineDto[] ArrayLines { get; set; } = new LineDto[0];
                public long[] Numbers { get; set; } = new long[0];
                public IList<int> NullableNumbers { get; set; } = new List<int>();
                public IEnumerable<IReadOnlyList<long>> Matrix { get; set; } = new List<IReadOnlyList<long>>();
                public ICollection<string> Tags { get; set; } = new List<string>();
                public IReadOnlyList<string> Statuses { get; set; } = new List<string>();
                public string Internal { get; set; } = "kept";
                public required string Code { get; init; }
            }

            public sealed record OrderSummary(long Id, string Name, int Count = 7)
            {
                public string? Notes { get; init; }
            }

            [GenerateMappings(MaxDepth = 16)]
            public static partial class OrderMappings
            {
                [MapMember(nameof(Order.Name), nameof(OrderDto.CustomerName))]
                [IgnoreMember(nameof(OrderDto.Internal))]
                public static partial OrderDto ToDto(Order source);

                [MapMember(nameof(Order.Name), nameof(OrderDto.CustomerName))]
                [IgnoreMember(nameof(OrderDto.Internal))]
                public static partial void ToDto(Order source, OrderDto destination);

                public static partial LineDto ToDto(Line source);

                internal static partial PointDto ToDto(Point source);

                [IgnoreMember(nameof(OrderSummary.Count))]
                public static partial OrderSummary ToSummary(Order source);
            }
        }
        """;
}
