namespace Aster.Mapping.Tests;

public sealed class MappingEdgeCasesTests
{
    private enum StatusA
    {
        Pending = 0,
        Active = 1,
    }

    private enum StatusB
    {
        Pending = 10,
        Active = 20,
    }

    private sealed class TreeNode
    {
        public string Name { get; set; } = string.Empty;
        public List<TreeNode> Children { get; set; } = [];
    }

    private sealed class TreeNodeDto
    {
        public string Name { get; set; } = string.Empty;
        public List<TreeNodeDto> Children { get; set; } = [];
    }

    private sealed class NullableEnumSource
    {
        public string? RoleText { get; set; }
        public StatusA? Status { get; set; }
        public StatusA? StatusName { get; set; }
    }

    private sealed class NullableEnumDest
    {
        public StatusA? RoleText { get; set; }
        public StatusB? Status { get; set; }
        public string? StatusName { get; set; }
    }

    private sealed class EvalCountSource
    {
        public int Calls { get; private set; }

        public string Compute()
        {
            Calls++;
            return "computed";
        }
    }

    private sealed class EvalCountDest
    {
        public string Value { get; set; } = string.Empty;
    }

    private sealed class CtorWithMutablePropDest
    {
        public CtorWithMutablePropDest(int id)
        {
            Id = id;
        }

        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    private sealed class SimpleSrc
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    private sealed class JaggedBox
    {
        public List<List<int>> Items { get; set; } = [];
    }

    private sealed class NestedMapItemSrc
    {
        public int Value { get; set; }
    }

    private sealed class NestedMapItemStructDst
    {
        public int Value { get; set; }
    }

    private readonly struct ValueDest
    {
        public ValueDest(int value) => Value = value;

        public int Value { get; }
    }

    private sealed class CollectionOfClassSource
    {
        public List<NestedMapItemSrc?> Items { get; set; } = [];
    }

    private sealed class CollectionOfStructDest
    {
        public List<ValueDest> Items { get; set; } = [];
    }

    [Fact]
    public void CyclicGraphViaCollection_ThrowsMappingException_NoStackOverflow()
    {
        var config = new MappingConfiguration { MaxDepth = 8 };
        config.CreateMap<TreeNode, TreeNodeDto>();
        var mapper = config.BuildMapper();

        var root = new TreeNode { Name = "root" };
        root.Children.Add(root);

        var ex = Assert.Throws<MappingException>(() => mapper.Map<TreeNode, TreeNodeDto>(root));
        Assert.Contains("8", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void NullableEnumConversions_HandleNullAndNonNull()
    {
        var config = new MappingConfiguration();
        config.CreateMap<NullableEnumSource, NullableEnumDest>();
        var mapper = config.BuildMapper();

        var nullMapped = mapper.Map<NullableEnumSource, NullableEnumDest>(new NullableEnumSource
        {
            RoleText = null,
            Status = null,
            StatusName = null,
        });
        Assert.Null(nullMapped.RoleText);
        Assert.Null(nullMapped.Status);
        Assert.Null(nullMapped.StatusName);

        var nonNullMapped = mapper.Map<NullableEnumSource, NullableEnumDest>(new NullableEnumSource
        {
            RoleText = "Active",
            Status = StatusA.Pending,
            StatusName = StatusA.Active,
        });
        Assert.Equal(StatusA.Active, nonNullMapped.RoleText);
        Assert.Equal(StatusB.Pending, nonNullMapped.Status);
        Assert.Equal("Active", nonNullMapped.StatusName);
    }

    [Fact]
    public void MapFrom_ExpressionEvaluatedOnce()
    {
        var config = new MappingConfiguration();
        config.CreateMap<EvalCountSource, EvalCountDest>()
            .ForMember(d => d.Value, o => o.MapFrom(s => s.Compute()));
        var mapper = config.BuildMapper();

        var src = new EvalCountSource();
        var dst = mapper.Map<EvalCountSource, EvalCountDest>(src);
        Assert.Equal("computed", dst.Value);
        Assert.Equal(1, src.Calls);
    }

    [Fact]
    public void MapIntoExisting_CtorParamWithMutableSetter_Succeeds()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSrc, CtorWithMutablePropDest>();
        var mapper = config.BuildMapper();

        var existing = new CtorWithMutablePropDest(1) { Name = "old" };
        var result = mapper.Map(new SimpleSrc { Id = 2, Name = "new" }, existing);

        Assert.Same(existing, result);
        Assert.Equal(2, existing.Id);
        Assert.Equal("new", existing.Name);
    }

    [Fact]
    public void Collection_NullClassElementMappedToNonNullableStruct_ThrowsMappingException()
    {
        var config = new MappingConfiguration();
        config.CreateMap<NestedMapItemSrc, ValueDest>();
        config.CreateMap<CollectionOfClassSource, CollectionOfStructDest>();
        var mapper = config.BuildMapper();

        Assert.Throws<MappingException>(() =>
            mapper.Map<CollectionOfClassSource, CollectionOfStructDest>(
                new CollectionOfClassSource { Items = [new NestedMapItemSrc { Value = 1 }, null] }));
    }

    [Fact]
    public void Configuration_MutationAfterBuild_ThrowsInvalidOperation()
    {
        var config = new MappingConfiguration();
        config.CreateMap<NestedMapItemSrc, NestedMapItemStructDst>();
        _ = config.BuildMapper();

        Assert.Throws<InvalidOperationException>(() => config.MaxDepth = 10);
        Assert.Throws<InvalidOperationException>(() => config.CreateMap<SimpleSrc, SimpleSrc>());
        Assert.Throws<InvalidOperationException>(() => config.AddConverter<int, string>(i => i.ToString(System.Globalization.CultureInfo.InvariantCulture)));
    }

    [Fact]
    public void Configuration_NullGuardArguments_ThrowArgumentNull()
    {
        var config = new MappingConfiguration();
        Assert.Throws<ArgumentNullException>(() => config.AddConverter((ITypeConverter<int, string>)null!));
        Assert.Throws<ArgumentNullException>(() => config.AddConverter((Func<int, string>)null!));

        var expr = config.CreateMap<SimpleSrc, SimpleSrc>();
        Assert.Throws<ArgumentNullException>(() => expr.ForMember<int>(null!, _ => { }));
        Assert.Throws<ArgumentNullException>(() => expr.ForMember(d => d.Id, null!));
        Assert.Throws<ArgumentNullException>(() => expr.Ignore<int>(null!));
        Assert.Throws<ArgumentNullException>(() => expr.ForMember(d => d.Id, o => o.MapFrom<int>(null!)));
    }

    [Fact]
    public void JaggedCollection_MapsNewNestedLists()
    {
        var config = new MappingConfiguration();
        config.CreateMap<JaggedBox, JaggedBox>();
        var mapper = config.BuildMapper();

        var inner = new List<int> { 1, 2 };
        var src = new JaggedBox { Items = [inner] };
        var dst = mapper.Map<JaggedBox, JaggedBox>(src);

        Assert.NotSame(src.Items, dst.Items);
        Assert.NotSame(inner, dst.Items[0]);
        Assert.Equal([1, 2], dst.Items[0]);
    }
}
