namespace Aster.Mapping.Tests;

public sealed class NestedDepthAndConverterTests
{
    private sealed class ChildSource
    {
        public string Label { get; set; } = string.Empty;
    }

    private sealed class ChildDest
    {
        public string Label { get; set; } = string.Empty;
    }

    private sealed class ParentSource
    {
        public ChildSource? Child { get; set; }
    }

    private sealed class ParentDest
    {
        public ChildDest? Child { get; set; }
    }

    private sealed class NodeSource
    {
        public string Name { get; set; } = string.Empty;
        public NodeSource? Next { get; set; }
    }

    private sealed class NodeDest
    {
        public string Name { get; set; } = string.Empty;
        public NodeDest? Next { get; set; }
    }

    private sealed class Tag
    {
        public string Value { get; set; } = string.Empty;
    }

    private sealed class TagHolder
    {
        public Tag Tag { get; set; } = new();
    }

    private sealed class TagUpperConverter : ITypeConverter<Tag, Tag>
    {
        public Tag Convert(Tag source) => new() { Value = source.Value.ToUpperInvariant() };
    }

    [Fact]
    public void Nested_NullComplexMember_NullDestination()
    {
        var config = new MappingConfiguration();
        config.CreateMap<ChildSource, ChildDest>();
        config.CreateMap<ParentSource, ParentDest>();
        var mapper = config.BuildMapper();

        var mapped = mapper.Map<ParentSource, ParentDest>(new ParentSource { Child = null });
        Assert.Null(mapped.Child);
    }

    [Fact]
    public void Nested_NoMapOrConverter_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<ParentSource, ParentDest>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e =>
            e.Contains("Child", StringComparison.Ordinal)
            && e.Contains(nameof(ChildSource), StringComparison.Ordinal)
            && e.Contains(nameof(ChildDest), StringComparison.Ordinal));
    }

    [Fact]
    public void Nested_RecursiveType_MapsFiniteTree()
    {
        var config = new MappingConfiguration();
        config.CreateMap<NodeSource, NodeDest>();
        var mapper = config.BuildMapper();

        var root = new NodeSource
        {
            Name = "root",
            Next = new NodeSource
            {
                Name = "child",
                Next = new NodeSource { Name = "leaf" },
            },
        };

        var mapped = mapper.Map<NodeSource, NodeDest>(root);
        Assert.Equal("root", mapped.Name);
        Assert.NotNull(mapped.Next);
        Assert.Equal("child", mapped.Next.Name);
        Assert.NotNull(mapped.Next.Next);
        Assert.Equal("leaf", mapped.Next.Next.Name);
        Assert.Null(mapped.Next.Next.Next);
    }

    [Fact]
    public void Nested_CyclicGraph_ThrowsMappingException_NoStackOverflow()
    {
        var config = new MappingConfiguration();
        config.CreateMap<NodeSource, NodeDest>();
        var mapper = config.BuildMapper();

        var a = new NodeSource { Name = "a" };
        var b = new NodeSource { Name = "b", Next = a };
        a.Next = b;

        var ex = Assert.Throws<MappingException>(() => mapper.Map<NodeSource, NodeDest>(a));
        Assert.Contains("64", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void MaxDepth_Exceeded_ThrowsMappingException()
    {
        var config = new MappingConfiguration { MaxDepth = 2 };
        config.CreateMap<NodeSource, NodeDest>();
        var mapper = config.BuildMapper();

        var depth2 = new NodeSource
        {
            Name = "0",
            Next = new NodeSource
            {
                Name = "1",
                Next = new NodeSource { Name = "2" },
            },
        };

        var ok = mapper.Map<NodeSource, NodeDest>(depth2);
        Assert.Equal("2", ok.Next!.Next!.Name);

        depth2.Next.Next.Next = new NodeSource { Name = "3" };
        var ex = Assert.Throws<MappingException>(() => mapper.Map<NodeSource, NodeDest>(depth2));
        Assert.Contains("2", ex.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MinValue)]
    public void MaxDepth_LessThanOne_Throws(int invalidDepth)
    {
        var config = new MappingConfiguration();
        Assert.Throws<ArgumentOutOfRangeException>(() => config.MaxDepth = invalidDepth);
    }

    [Fact]
    public void Converter_PreferredOverSameTypeAssign_TopLevelAndMember()
    {
        var config = new MappingConfiguration();
        config.AddConverter(new TagUpperConverter());
        config.CreateMap<TagHolder, TagHolder>();
        var mapper = config.BuildMapper();

        var tag = new Tag { Value = "hello" };
        var topLevel = mapper.Map<Tag, Tag>(tag);
        Assert.NotSame(tag, topLevel);
        Assert.Equal("HELLO", topLevel.Value);

        var holder = mapper.Map<TagHolder, TagHolder>(new TagHolder { Tag = tag });
        Assert.NotSame(tag, holder.Tag);
        Assert.Equal("HELLO", holder.Tag.Value);
    }

    [Fact]
    public void Converter_FuncAndInterfaceOverloads()
    {
        var config = new MappingConfiguration();
        config.AddConverter<int, string>(n => $"#{n}");
        config.AddConverter(new TagUpperConverter());
        var mapper = config.BuildMapper();

        Assert.Equal("#42", mapper.Map<int, string>(42));
        Assert.Equal("ABC", mapper.Map<Tag, Tag>(new Tag { Value = "abc" }).Value);
    }

    [Fact]
    public void SameType_NoMap_AssignsReference_NotDeepCopy()
    {
        var config = new MappingConfiguration();
        config.CreateMap<TagHolder, TagHolder>();
        var mapper = config.BuildMapper();

        var originalTag = new Tag { Value = "shared" };
        var mapped = mapper.Map<TagHolder, TagHolder>(new TagHolder { Tag = originalTag });

        Assert.Same(originalTag, mapped.Tag);
    }
}
