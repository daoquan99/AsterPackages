using System.Text.Json;
using Aster.Mapping.Internal;

namespace Aster.Mapping.Tests.Inline;

/// <summary>
/// Nested-map inlining (tech-design-p6-p9 §5.2, test-plan-p6-p9 §5.2): inline on/off must give identical results and
/// identical exception type + message; recursive maps keep using the slot delegate; budgets fall back to the slot.
/// </summary>
public sealed class InlineNestedMapsTests
{
    public sealed class NodeSource
    {
        public string Name { get; set; } = string.Empty;
        public NodeSource? Next { get; set; }
    }

    public sealed class NodeDest
    {
        public string Name { get; set; } = string.Empty;
        public NodeDest? Next { get; set; }
    }

    public sealed class PingSource
    {
        public int Id { get; set; }
        public PongSource? Pong { get; set; }
    }

    public sealed class PongSource
    {
        public int Id { get; set; }
        public PingSource? Ping { get; set; }
    }

    public sealed class PingDest
    {
        public int Id { get; set; }
        public PongDest? Pong { get; set; }
    }

    public sealed class PongDest
    {
        public int Id { get; set; }
        public PingDest? Ping { get; set; }
    }

    public sealed class OrderSource
    {
        public int Id { get; set; }
        public CustomerSource? Customer { get; set; }
        public PointSource Location { get; set; }
        public PointSource? MaybeLocation { get; set; }
        public List<LineSource> Lines { get; set; } = [];
        public LineSource[]? Extra { get; set; }
        public TotalsSource Totals { get; set; } = new(0m, "EUR");
    }

    public sealed class OrderDest
    {
        public long Id { get; set; }
        public CustomerDest? Customer { get; set; }
        public PointDest Location { get; set; }
        public PointDest? MaybeLocation { get; set; }
        public IReadOnlyList<LineDest> Lines { get; set; } = [];
        public LineDest[]? Extra { get; set; }
        public TotalsDest? Totals { get; set; }
    }

    public sealed class CustomerSource
    {
        public string Name { get; set; } = string.Empty;
        public AddressSource? Address { get; set; }
    }

    public sealed class CustomerDest
    {
        public string Name { get; set; } = string.Empty;
        public AddressDest? Address { get; set; }
    }

    public sealed class AddressSource
    {
        public string City { get; set; } = string.Empty;
        public int? Zip { get; set; }
    }

    public sealed class AddressDest
    {
        public string City { get; set; } = string.Empty;
        public int Zip { get; set; }
    }

    public struct PointSource
    {
        public int X { get; set; }
        public int Y { get; set; }
    }

    public struct PointDest
    {
        public long X { get; set; }
        public long Y { get; set; }
    }

    public sealed class LineSource
    {
        public string Sku { get; set; } = string.Empty;
        public int Quantity { get; set; }
    }

    public sealed class LineDest
    {
        public string Sku { get; set; } = string.Empty;
        public int Quantity { get; set; }
    }

    public sealed record TotalsSource(decimal Amount, string Currency);

    public sealed record TotalsDest(decimal Amount, string Currency);

    public sealed class LeafSource
    {
        public string P00 { get; set; } = "0"; public string P01 { get; set; } = "1"; public string P02 { get; set; } = "2";
        public string P03 { get; set; } = "3"; public string P04 { get; set; } = "4"; public string P05 { get; set; } = "5";
        public string P06 { get; set; } = "6"; public string P07 { get; set; } = "7"; public string P08 { get; set; } = "8";
        public string P09 { get; set; } = "9"; public string P10 { get; set; } = "10"; public string P11 { get; set; } = "11";
        public string P12 { get; set; } = "12"; public string P13 { get; set; } = "13"; public string P14 { get; set; } = "14";
        public string P15 { get; set; } = "15"; public string P16 { get; set; } = "16"; public string P17 { get; set; } = "17";
        public string P18 { get; set; } = "18"; public string P19 { get; set; } = "19";
    }

    public sealed class LeafDest
    {
        public string P00 { get; set; } = ""; public string P01 { get; set; } = ""; public string P02 { get; set; } = "";
        public string P03 { get; set; } = ""; public string P04 { get; set; } = ""; public string P05 { get; set; } = "";
        public string P06 { get; set; } = ""; public string P07 { get; set; } = ""; public string P08 { get; set; } = "";
        public string P09 { get; set; } = ""; public string P10 { get; set; } = ""; public string P11 { get; set; } = "";
        public string P12 { get; set; } = ""; public string P13 { get; set; } = ""; public string P14 { get; set; } = "";
        public string P15 { get; set; } = ""; public string P16 { get; set; } = ""; public string P17 { get; set; } = "";
        public string P18 { get; set; } = ""; public string P19 { get; set; } = "";
    }

    public sealed class WideSource
    {
        public LeafSource? A00 { get; set; } = new(); public LeafSource? A01 { get; set; } = new(); public LeafSource? A02 { get; set; } = new();
        public LeafSource? A03 { get; set; } = new(); public LeafSource? A04 { get; set; } = new(); public LeafSource? A05 { get; set; } = new();
        public LeafSource? A06 { get; set; } = new(); public LeafSource? A07 { get; set; } = new(); public LeafSource? A08 { get; set; } = new();
        public LeafSource? A09 { get; set; } = new(); public LeafSource? A10 { get; set; } = new(); public LeafSource? A11 { get; set; } = new();
        public LeafSource? A12 { get; set; } = new(); public LeafSource? A13 { get; set; } = new(); public LeafSource? A14 { get; set; } = new();
        public LeafSource? A15 { get; set; } = new(); public LeafSource? A16 { get; set; } = new(); public LeafSource? A17 { get; set; } = new();
        public LeafSource? A18 { get; set; } = new(); public LeafSource? A19 { get; set; } = new(); public LeafSource? A20 { get; set; } = new();
        public LeafSource? A21 { get; set; } = new(); public LeafSource? A22 { get; set; } = new(); public LeafSource? A23 { get; set; } = new();
        public LeafSource? A24 { get; set; } = new(); public LeafSource? A25 { get; set; } = new(); public LeafSource? A26 { get; set; } = new();
        public LeafSource? A27 { get; set; } = new(); public LeafSource? A28 { get; set; } = new(); public LeafSource? A29 { get; set; }
    }

    public sealed class WideDest
    {
        public LeafDest? A00 { get; set; } public LeafDest? A01 { get; set; } public LeafDest? A02 { get; set; }
        public LeafDest? A03 { get; set; } public LeafDest? A04 { get; set; } public LeafDest? A05 { get; set; }
        public LeafDest? A06 { get; set; } public LeafDest? A07 { get; set; } public LeafDest? A08 { get; set; }
        public LeafDest? A09 { get; set; } public LeafDest? A10 { get; set; } public LeafDest? A11 { get; set; }
        public LeafDest? A12 { get; set; } public LeafDest? A13 { get; set; } public LeafDest? A14 { get; set; }
        public LeafDest? A15 { get; set; } public LeafDest? A16 { get; set; } public LeafDest? A17 { get; set; }
        public LeafDest? A18 { get; set; } public LeafDest? A19 { get; set; } public LeafDest? A20 { get; set; }
        public LeafDest? A21 { get; set; } public LeafDest? A22 { get; set; } public LeafDest? A23 { get; set; }
        public LeafDest? A24 { get; set; } public LeafDest? A25 { get; set; } public LeafDest? A26 { get; set; }
        public LeafDest? A27 { get; set; } public LeafDest? A28 { get; set; } public LeafDest? A29 { get; set; }
    }

    // Ten-level non-recursive chain (distinct types per level) to exercise the inline depth limit (8).
    public sealed class S0 { public S1? N { get; set; } public int V { get; set; } }
    public sealed class S1 { public S2? N { get; set; } public int V { get; set; } }
    public sealed class S2 { public S3? N { get; set; } public int V { get; set; } }
    public sealed class S3 { public S4? N { get; set; } public int V { get; set; } }
    public sealed class S4 { public S5? N { get; set; } public int V { get; set; } }
    public sealed class S5 { public S6? N { get; set; } public int V { get; set; } }
    public sealed class S6 { public S7? N { get; set; } public int V { get; set; } }
    public sealed class S7 { public S8? N { get; set; } public int V { get; set; } }
    public sealed class S8 { public S9? N { get; set; } public int V { get; set; } }
    public sealed class S9 { public S10? N { get; set; } public int V { get; set; } }
    public sealed class S10 { public int V { get; set; } }
    public sealed class D0 { public D1? N { get; set; } public int V { get; set; } }
    public sealed class D1 { public D2? N { get; set; } public int V { get; set; } }
    public sealed class D2 { public D3? N { get; set; } public int V { get; set; } }
    public sealed class D3 { public D4? N { get; set; } public int V { get; set; } }
    public sealed class D4 { public D5? N { get; set; } public int V { get; set; } }
    public sealed class D5 { public D6? N { get; set; } public int V { get; set; } }
    public sealed class D6 { public D7? N { get; set; } public int V { get; set; } }
    public sealed class D7 { public D8? N { get; set; } public int V { get; set; } }
    public sealed class D8 { public D9? N { get; set; } public int V { get; set; } }
    public sealed class D9 { public D10? N { get; set; } public int V { get; set; } }
    public sealed class D10 { public int V { get; set; } }

    [Fact]
    public void Recursive_SelfReferencing_NotInlined_DepthErrorUnchanged()
    {
        var a = new NodeSource { Name = "a" };
        a.Next = new NodeSource { Name = "b", Next = a };

        var results = BothModes(
            c => c.CreateMap<NodeSource, NodeDest>(),
            m => m.Map<NodeSource, NodeDest>(a),
            out var mappers);

        var inlined = Compiled(mappers[true]);
        Assert.Equal(0, inlined.InlinedNestedMapCount);
        Assert.True(inlined.SlotNestedMapCount > 0);
        AssertSameOutcome(results);
        var error = Assert.IsType<MappingException>(results[true].Error);
        Assert.Equal(
            $"Maximum mapping depth (64) exceeded while mapping from '{typeof(NodeSource).FullName}' to '{typeof(NodeDest).FullName}'.",
            error.Message);
    }

    [Fact]
    public void MutualRecursion_NotInlined()
    {
        var ping = new PingSource { Id = 1, Pong = new PongSource { Id = 2, Ping = new PingSource { Id = 3 } } };

        var results = BothModes(
            c =>
            {
                c.CreateMap<PingSource, PingDest>();
                c.CreateMap<PongSource, PongDest>();
            },
            m => m.Map<PingSource, PingDest>(ping),
            out var mappers);

        Assert.Equal(0, Compiled(mappers[true]).InlinedNestedMapCount);
        AssertSameOutcome(results);
        var mapped = Assert.IsType<PingDest>(results[true].Value);
        Assert.Equal(3, mapped.Pong!.Ping!.Id);
    }

    [Fact]
    public void NonRecursiveGraph_InlineOn_SameResultsAsOff_AndInlinesChildren()
    {
        var source = CreateOrder();
        var results = BothModes(ConfigureOrder, m => m.Map<OrderSource, OrderDest>(source), out var mappers);

        var on = Compiled(mappers[true]);
        var off = Compiled(mappers[false]);
        Assert.True(on.InlinedNestedMapCount > 0);
        Assert.Equal(0, on.SlotNestedMapCount);
        Assert.Equal(0, off.InlinedNestedMapCount);
        Assert.True(off.SlotNestedMapCount > 0);
        AssertSameOutcome(results);

        var mapped = Assert.IsType<OrderDest>(results[true].Value);
        Assert.Equal("Berlin", mapped.Customer!.Address!.City);
        Assert.Equal(10115, mapped.Customer.Address.Zip);
        Assert.Equal(3L, mapped.Location.Y);
        Assert.Null(mapped.MaybeLocation);
        Assert.Equal(2, mapped.Lines.Count);
        Assert.Equal("EUR", mapped.Totals!.Currency);
    }

    [Fact]
    public void NonRecursiveGraph_NullChildren_SameResults()
    {
        var source = CreateOrder();
        source.Customer = null;
        source.Extra = null;
        var results = BothModes(ConfigureOrder, m => m.Map<OrderSource, OrderDest>(source), out _);
        AssertSameOutcome(results);
        var mapped = Assert.IsType<OrderDest>(results[true].Value);
        Assert.Null(mapped.Customer);
        Assert.Null(mapped.Extra);
    }

    [Fact]
    public void NonRecursiveGraph_InlinedNullToNonNullable_SameException()
    {
        var source = CreateOrder();
        source.Customer!.Address!.Zip = null;
        var results = BothModes(ConfigureOrder, m => m.Map<OrderSource, OrderDest>(source), out _);
        AssertSameOutcome(results);
        var error = Assert.IsType<MappingException>(results[true].Error);
        Assert.Equal("Cannot map null value to non-nullable type 'System.Int32'.", error.Message);
    }

    [Fact]
    public void NonRecursiveGraph_IntoExistingAndObjectOverload_SameResults()
    {
        var source = CreateOrder();
        var into = BothModes(ConfigureOrder, m => m.Map(source, new OrderDest()), out _);
        AssertSameOutcome(into);

        var obj = BothModes(ConfigureOrder, m => m.Map<OrderDest>(source), out _);
        AssertSameOutcome(obj);
    }

    [Fact]
    public void Depth_ExceededThroughInlinedChain_SameMessage()
    {
        var source = CreateChain(10);
        var results = BothModes(
            c =>
            {
                c.MaxDepth = 4;
                ConfigureChain(c);
            },
            m => m.Map<S0, D0>(source),
            out var mappers);

        Assert.True(Compiled(mappers[true]).InlinedNestedMapCount > 0);
        AssertSameOutcome(results);
        var error = Assert.IsType<MappingException>(results[true].Error);
        Assert.Equal(
            $"Maximum mapping depth (4) exceeded while mapping from '{typeof(S5).FullName}' to '{typeof(D5).FullName}'.",
            error.Message);
    }

    [Fact]
    public void InlineDepthLimit_FallsBackToSlot_SameResults()
    {
        var source = CreateChain(10);
        var results = BothModes(ConfigureChain, m => m.Map<S0, D0>(source), out var mappers);

        var on = Compiled(mappers[true]);
        Assert.True(on.InlinedNestedMapCount > 0);
        Assert.True(on.SlotNestedMapCount > 0, "S0 -> D0 inlines at most 8 levels; level 9 must use the slot.");
        AssertSameOutcome(results);

        var mapped = Assert.IsType<D0>(results[true].Value);
        Assert.Equal(10, mapped.N!.N!.N!.N!.N!.N!.N!.N!.N!.N!.V);
    }

    [Fact]
    public void NodeBudgetExceeded_FallsBackToSlot()
    {
        var source = new WideSource();
        var results = BothModes(
            c =>
            {
                c.CreateMap<LeafSource, LeafDest>();
                c.CreateMap<WideSource, WideDest>();
            },
            m => m.Map<WideSource, WideDest>(source),
            out var mappers);

        var on = Compiled(mappers[true]);
        Assert.True(on.InlinedNestedMapCount > 0);
        Assert.True(on.SlotNestedMapCount > 0, "30 inlined leaves exceed the 2000-node budget, so some must use the slot.");
        Assert.True(MappingCompiler.InlineNodeBudget == 2000);
        AssertSameOutcome(results);

        var mapped = Assert.IsType<WideDest>(results[true].Value);
        Assert.Equal("19", mapped.A28!.P19);
        Assert.Null(mapped.A29);
    }

    [Fact]
    public void CompileCounter_Unchanged_AfterBuild_InlineOn()
    {
        var config = new MappingConfiguration { InlineNestedMaps = true };
        ConfigureOrder(config);
        var compiled = Compiled(config.BuildMapper());
        var afterBuild = compiled.CompileCount;

        var source = CreateOrder();
        for (var i = 0; i < 200; i++)
        {
            _ = compiled.Map<OrderSource, OrderDest>(source);
            _ = compiled.Map<OrderDest>(source);
            _ = compiled.Map(source, new OrderDest());
        }

        Assert.True(compiled.InlinedNestedMapCount > 0);
        Assert.Equal(afterBuild, compiled.CompileCount);
    }

    [Fact]
    public void Collection_EnumeratedOnce_InlineOnAndOff()
    {
        foreach (var inline in new[] { true, false })
        {
            var enumerations = 0;
            IEnumerable<LineSource> Lines()
            {
                enumerations++;
                yield return new LineSource { Sku = "x", Quantity = 1 };
                yield return new LineSource { Sku = "y", Quantity = 2 };
            }

            var config = new MappingConfiguration { InlineNestedMaps = inline };
            config.CreateMap<LineSource, LineDest>();
            config.CreateMap<LinesHolderSource, LinesHolderDest>();
            var mapper = config.BuildMapper();
            var mapped = mapper.Map<LinesHolderSource, LinesHolderDest>(new LinesHolderSource { Lines = Lines() });
            Assert.Equal(2, mapped.Lines.Count);
            Assert.Equal(1, enumerations);
        }
    }

    public sealed class LinesHolderSource
    {
        public IEnumerable<LineSource> Lines { get; set; } = [];
    }

    public sealed class LinesHolderDest
    {
        public List<LineDest> Lines { get; set; } = [];
    }

    private static void ConfigureOrder(MappingConfiguration config)
    {
        config.CreateMap<AddressSource, AddressDest>();
        config.CreateMap<CustomerSource, CustomerDest>();
        config.CreateMap<PointSource, PointDest>();
        config.CreateMap<LineSource, LineDest>();
        config.CreateMap<TotalsSource, TotalsDest>();
        config.CreateMap<OrderSource, OrderDest>();
    }

    private static OrderSource CreateOrder() => new()
    {
        Id = 7,
        Customer = new CustomerSource { Name = "Ada", Address = new AddressSource { City = "Berlin", Zip = 10115 } },
        Location = new PointSource { X = 2, Y = 3 },
        MaybeLocation = null,
        Lines = [new LineSource { Sku = "a", Quantity = 1 }, new LineSource { Sku = "b", Quantity = 2 }],
        Extra = [new LineSource { Sku = "c", Quantity = 3 }],
        Totals = new TotalsSource(12.5m, "EUR"),
    };

    private static void ConfigureChain(MappingConfiguration c)
    {
        c.CreateMap<S10, D10>();
        c.CreateMap<S9, D9>();
        c.CreateMap<S8, D8>();
        c.CreateMap<S7, D7>();
        c.CreateMap<S6, D6>();
        c.CreateMap<S5, D5>();
        c.CreateMap<S4, D4>();
        c.CreateMap<S3, D3>();
        c.CreateMap<S2, D2>();
        c.CreateMap<S1, D1>();
        c.CreateMap<S0, D0>();
    }

    private static S0 CreateChain(int lastValue) => new()
    {
        V = 0,
        N = new S1
        {
            V = 1,
            N = new S2
            {
                V = 2,
                N = new S3
                {
                    V = 3,
                    N = new S4
                    {
                        V = 4,
                        N = new S5
                        {
                            V = 5,
                            N = new S6
                            {
                                V = 6,
                                N = new S7 { V = 7, N = new S8 { V = 8, N = new S9 { V = 9, N = new S10 { V = lastValue } } } },
                            },
                        },
                    },
                },
            },
        },
    };

    private static CompiledMapper Compiled(IMapper mapper) => Assert.IsType<CompiledMapper>(mapper);

    private static Dictionary<bool, Outcome> BothModes(
        Action<MappingConfiguration> configure,
        Func<IMapper, object?> act,
        out Dictionary<bool, IMapper> mappers)
    {
        var results = new Dictionary<bool, Outcome>();
        mappers = [];
        foreach (var inline in new[] { true, false })
        {
            var config = new MappingConfiguration { InlineNestedMaps = inline };
            configure(config);
            var mapper = config.BuildMapper();
            mappers[inline] = mapper;
            try
            {
                results[inline] = new Outcome(act(mapper), null);
            }
            catch (Exception ex)
            {
                results[inline] = new Outcome(null, ex);
            }
        }

        return results;
    }

    private static void AssertSameOutcome(Dictionary<bool, Outcome> results)
    {
        var on = results[true];
        var off = results[false];
        Assert.Equal(off.Error?.GetType(), on.Error?.GetType());
        Assert.Equal(off.Error?.Message, on.Error?.Message);
        Assert.Equal(JsonSerializer.Serialize(off.Value), JsonSerializer.Serialize(on.Value));
    }

    private sealed record Outcome(object? Value, Exception? Error);
}
