namespace Aster.Mapping.Tests.Generated;

/// <summary>
/// Runtime integration of compile-time generated maps (tech-design-p6-p9 §5.4 "Runtime tích hợp", §R1.8 NIT15),
/// exercised with hand-written delegates shaped like generator output.
/// </summary>
public sealed class AddGeneratedMapTests
{
    public sealed class ChildSource
    {
        public string Name { get; set; } = string.Empty;
    }

    public sealed class ChildDest
    {
        public string Name { get; set; } = string.Empty;
    }

    public sealed class ParentSource
    {
        public ChildSource? Child { get; set; }
        public List<ChildSource> Children { get; set; } = [];
    }

    public sealed class ParentDest
    {
        public ChildDest? Child { get; set; }
        public List<ChildDest> Children { get; set; } = [];
    }

    private static ChildDest GeneratedChild(ChildSource source, int depth, int maxDepth) =>
        new() { Name = $"{source.Name}@{depth}/{maxDepth}" };

    private static ChildDest GeneratedChildInto(ChildSource source, ChildDest destination, int depth, int maxDepth)
    {
        destination.Name = $"into:{source.Name}@{depth}/{maxDepth}";
        return destination;
    }

    private static string Fingerprint<TSource, TDestination>() =>
        GeneratedMappingSupport.ComputeFingerprint(typeof(TSource), typeof(TDestination));

    [Fact]
    public void GeneratedMap_TopLevel_UsesDepthZeroAndConfiguredMaxDepth()
    {
        var config = new MappingConfiguration { MaxDepth = 9 };
        config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, GeneratedChildInto, Fingerprint<ChildSource, ChildDest>());
        var mapper = config.BuildMapper();

        Assert.Equal("a@0/9", mapper.Map<ChildSource, ChildDest>(new ChildSource { Name = "a" }).Name);
        Assert.Equal("b@0/9", mapper.Map<ChildDest>(new ChildSource { Name = "b" }).Name);
        var existing = new ChildDest();
        Assert.Same(existing, mapper.Map(new ChildSource { Name = "c" }, existing));
        Assert.Equal("into:c@0/9", existing.Name);
    }

    [Fact]
    public void GeneratedMap_NestedInRuntimeMap_ReceivesDepthPlusOne_AndNullHandledByRuntime()
    {
        foreach (var inline in new[] { true, false })
        {
            var config = new MappingConfiguration { MaxDepth = 5, InlineNestedMaps = inline };
            config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
            config.CreateMap<ParentSource, ParentDest>();
            var mapper = config.BuildMapper();

            var mapped = mapper.Map<ParentSource, ParentDest>(new ParentSource
            {
                Child = new ChildSource { Name = "x" },
                Children = [new ChildSource { Name = "y" }],
            });

            Assert.Equal("x@1/5", mapped.Child!.Name);
            Assert.Equal("y@1/5", mapped.Children[0].Name);
            Assert.Null(mapper.Map<ParentSource, ParentDest>(new ParentSource { Child = null }).Child);
        }
    }

    [Fact]
    public void GeneratedMap_WithoutMapInto_MapIntoThrowsMappingException()
    {
        var config = new MappingConfiguration();
        config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
        var mapper = config.BuildMapper();

        var ex = Assert.Throws<MappingException>(() => mapper.Map(new ChildSource(), new ChildDest()));
        Assert.Equal(
            $"Generated mapping from '{typeof(ChildSource).FullName}' to '{typeof(ChildDest).FullName}' does not support mapping into an existing destination instance.",
            ex.Message);
    }

    [Fact]
    public void GeneratedMap_DuplicateWithCreateMap_ConfigErrorEitherOrder()
    {
        var first = new MappingConfiguration();
        first.CreateMap<ChildSource, ChildDest>();
        first.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
        var ex1 = Assert.Throws<MappingConfigurationException>(() => first.BuildMapper());
        Assert.Contains(ex1.Errors, e => e.StartsWith("Duplicate mapping registered for", StringComparison.Ordinal));

        var second = new MappingConfiguration();
        second.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
        second.CreateMap<ChildSource, ChildDest>();
        var ex2 = Assert.Throws<MappingConfigurationException>(() => second.BuildMapper());
        Assert.Contains(ex2.Errors, e => e.StartsWith("Duplicate mapping registered for", StringComparison.Ordinal));

        var third = new MappingConfiguration();
        third.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
        third.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
        var ex3 = Assert.Throws<MappingConfigurationException>(() => third.BuildMapper());
        Assert.Single(ex3.Errors);
    }

    [Fact]
    public void GeneratedMap_ConverterStillWinsTopLevel()
    {
        var config = new MappingConfiguration();
        config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
        config.AddConverter<ChildSource, ChildDest>(s => new ChildDest { Name = "converted" });
        var mapper = config.BuildMapper();
        Assert.Equal("converted", mapper.Map<ChildSource, ChildDest>(new ChildSource()).Name);
    }

    [Fact]
    public void GeneratedMap_StaleFingerprint_ConfigError()
    {
        var config = new MappingConfiguration();
        var stale = Fingerprint<ChildSource, ChildDest>().Replace("Name:System.String:rw", "Name:System.Int32:rw", StringComparison.Ordinal);
        config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, stale);
        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        var error = Assert.Single(ex.Errors);
        Assert.Equal(
            $"Generated map for '{typeof(ChildSource).FullName} -> {typeof(ChildDest).FullName}' is stale; rebuild the project that declares it.",
            error);
    }

    [Fact]
    public void GeneratedMap_ArgumentValidation_AndAfterBuild()
    {
        var config = new MappingConfiguration();
        Assert.Throws<ArgumentNullException>(() => config.AddGeneratedMap<ChildSource, ChildDest>(null!, null, "x"));
        Assert.Throws<ArgumentNullException>(() => config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, null!));
        _ = config.BuildMapper();
        Assert.Throws<InvalidOperationException>(() =>
            config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>()));
    }

    [Fact]
    public void GeneratedMap_NotCompiled_CompileCounterOnlyCountsRuntimeMaps()
    {
        var config = new MappingConfiguration();
        config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, null, Fingerprint<ChildSource, ChildDest>());
        var mapper = Assert.IsType<CompiledMapper>(config.BuildMapper());
        Assert.Equal(0, mapper.CompileCount);
    }

    public sealed class SecondSource
    {
        public int Value { get; set; }
    }

    public sealed class SecondDest
    {
        public int Value { get; set; }
    }

    [Fact]
    public void GeneratedOnly_MultipleMaps_SupportsTypedAndObjectMapAndMapInto_WithoutRuntimeCompile()
    {
        var config = new MappingConfiguration { MaxDepth = 7 };
        config.AddGeneratedMap<ChildSource, ChildDest>(GeneratedChild, GeneratedChildInto, Fingerprint<ChildSource, ChildDest>());
        config.AddGeneratedMap<SecondSource, SecondDest>(
            (s, depth, maxDepth) => new SecondDest { Value = s.Value + depth + maxDepth },
            (s, d, depth, _) =>
            {
                d.Value = s.Value * 10 + depth;
                return d;
            },
            Fingerprint<SecondSource, SecondDest>());

        var mapper = Assert.IsType<CompiledMapper>(config.BuildMapper());
        Assert.Equal(0, mapper.CompileCount);

        object boxedChild = new ChildSource { Name = "obj-child" };
        object boxedSecond = new SecondSource { Value = 5 };

        Assert.Equal("obj-child@0/7", mapper.Map<ChildDest>(boxedChild).Name);
        Assert.Equal(12, mapper.Map<SecondDest>(boxedSecond).Value);

        Assert.Equal("typed@0/7", mapper.Map<ChildSource, ChildDest>(new ChildSource { Name = "typed" }).Name);
        Assert.Equal(10, mapper.Map<SecondSource, SecondDest>(new SecondSource { Value = 3 }).Value);

        var existingSecond = new SecondDest();
        Assert.Same(existingSecond, mapper.Map(new SecondSource { Value = 4 }, existingSecond));
        Assert.Equal(40, existingSecond.Value);

        Assert.Throws<MappingException>(() => mapper.Map<SecondDest>(new ChildSource { Name = "unmapped" }));
        Assert.Equal(0, mapper.CompileCount);
    }
}
