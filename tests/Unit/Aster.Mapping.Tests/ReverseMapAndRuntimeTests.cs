namespace Aster.Mapping.Tests;

public sealed class ReverseMapAndRuntimeTests
{
    private sealed class PersonEntity
    {
        public int Id { get; set; }
        public string FirstName { get; set; } = string.Empty;
        public string LastName { get; set; } = string.Empty;
        public string InternalCode { get; set; } = string.Empty;
    }

    private sealed class PersonDto
    {
        public int Id { get; set; }
        public string GivenName { get; set; } = string.Empty;
        public string FamilyName { get; set; } = string.Empty;
    }

    private sealed class FullNameDto
    {
        public int Id { get; set; }
        public string FullName { get; set; } = string.Empty;
    }

    private class BaseSource
    {
        public int Id { get; set; }
    }

    private sealed class DerivedSource : BaseSource
    {
        public string Extra { get; set; } = string.Empty;
    }

    private sealed class TargetDto
    {
        public int Id { get; set; }
    }

    private sealed class MutableDest
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public string Preserved { get; set; } = string.Empty;
    }

    private sealed class SimpleSource
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    private sealed record CtorOnlyRecord(int Id, string Name);

    [Fact]
    public void ReverseMap_SimpleMembers_Works()
    {
        var config = new MappingConfiguration();
        config.CreateMap<PersonEntity, PersonDto>()
            .ForMember(d => d.GivenName, o => o.MapFrom(s => s.FirstName))
            .ForMember(d => d.FamilyName, o => o.MapFrom(s => s.LastName))
            .ReverseMap()
            .Ignore(e => e.InternalCode);

        var mapper = config.BuildMapper();

        var dto = mapper.Map<PersonEntity, PersonDto>(new PersonEntity
        {
            Id = 1,
            FirstName = "Ada",
            LastName = "Lovelace",
            InternalCode = "SECRET",
        });
        Assert.Equal("Ada", dto.GivenName);
        Assert.Equal("Lovelace", dto.FamilyName);

        var back = mapper.Map<PersonDto, PersonEntity>(dto);
        Assert.Equal(1, back.Id);
        Assert.Equal("Ada", back.FirstName);
        Assert.Equal("Lovelace", back.LastName);
        Assert.Equal(string.Empty, back.InternalCode);
    }

    [Fact]
    public void ReverseMap_ComplexMapFrom_ReportsAmbiguous()
    {
        var config = new MappingConfiguration();
        config.CreateMap<PersonEntity, FullNameDto>()
            .ForMember(d => d.FullName, o => o.MapFrom(s => s.FirstName + " " + s.LastName))
            .ReverseMap();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("reverse map is ambiguous", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public void ReverseMap_ValidatedIndependently()
    {
        var config = new MappingConfiguration();
        config.CreateMap<PersonEntity, PersonDto>()
            .ForMember(d => d.GivenName, o => o.MapFrom(s => s.FirstName))
            .ForMember(d => d.FamilyName, o => o.MapFrom(s => s.LastName))
            .ReverseMap();
        // InternalCode on PersonEntity is NOT mapped and NOT ignored on the reverse map.

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("InternalCode", StringComparison.Ordinal));
    }

    [Fact]
    public void Map_NullSource_AllOverloads_ThrowArgumentNull()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSource, MutableDest>().Ignore(d => d.Preserved);
        var mapper = config.BuildMapper();

        Assert.Throws<ArgumentNullException>(() => mapper.Map<SimpleSource, MutableDest>(null!));
        Assert.Throws<ArgumentNullException>(() => mapper.Map<MutableDest>(null!));
        Assert.Throws<ArgumentNullException>(() => mapper.Map<SimpleSource, MutableDest>(null!, new MutableDest()));
    }

    [Fact]
    public void Map_NullDestination_ThrowsArgumentNull()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSource, MutableDest>().Ignore(d => d.Preserved);
        var mapper = config.BuildMapper();

        Assert.Throws<ArgumentNullException>(() =>
            mapper.Map<SimpleSource, MutableDest>(new SimpleSource { Id = 1, Name = "a" }, null!));
    }

    [Fact]
    public void MapObject_UsesExactRuntimeType_NotPolymorphic()
    {
        var config = new MappingConfiguration();
        config.CreateMap<BaseSource, TargetDto>();
        var mapper = config.BuildMapper();

        var baseOk = mapper.Map<TargetDto>(new BaseSource { Id = 5 });
        Assert.Equal(5, baseOk.Id);

        object derived = new DerivedSource { Id = 6, Extra = "x" };
        var ex = Assert.Throws<MappingException>(() => mapper.Map<TargetDto>(derived));
        Assert.Contains(nameof(DerivedSource), ex.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(TargetDto), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Map_NoConfig_ThrowsMappingExceptionWithTypeNames()
    {
        var config = new MappingConfiguration();
        var mapper = config.BuildMapper();

        var ex1 = Assert.Throws<MappingException>(() => mapper.Map<SimpleSource, TargetDto>(new SimpleSource()));
        Assert.Contains(nameof(SimpleSource), ex1.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(TargetDto), ex1.Message, StringComparison.Ordinal);

        var ex2 = Assert.Throws<MappingException>(() => mapper.Map(new SimpleSource(), new TargetDto()));
        Assert.Contains(nameof(SimpleSource), ex2.Message, StringComparison.Ordinal);
        Assert.Contains(nameof(TargetDto), ex2.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Map_IntoExistingDestination_PreservesIgnoredMembers()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSource, MutableDest>().Ignore(d => d.Preserved);
        var mapper = config.BuildMapper();

        var existing = new MutableDest { Id = 99, Name = "old", Preserved = "keep-me" };
        var returned = mapper.Map(new SimpleSource { Id = 1, Name = "new" }, existing);

        Assert.Same(existing, returned);
        Assert.Equal(1, existing.Id);
        Assert.Equal("new", existing.Name);
        Assert.Equal("keep-me", existing.Preserved);
    }

    [Fact]
    public void Map_IntoExistingDestination_CtorOnlyMember_Throws()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSource, CtorOnlyRecord>();
        var mapper = config.BuildMapper();

        var created = mapper.Map<SimpleSource, CtorOnlyRecord>(new SimpleSource { Id = 1, Name = "ok" });
        Assert.Equal(1, created.Id);

        Assert.Throws<MappingException>(() =>
            mapper.Map(new SimpleSource { Id = 2, Name = "fail" }, created));
    }

    [Fact]
    public async Task Mapper_ConcurrentUse_ThreadSafe()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSource, MutableDest>().Ignore(d => d.Preserved);
        var mapper = config.BuildMapper();

        var tasks = Enumerable.Range(0, 32).Select(i => Task.Run(() =>
        {
            for (var j = 0; j < 200; j++)
            {
                var src = new SimpleSource { Id = i * 1000 + j, Name = $"n-{i}-{j}" };
                var dst = mapper.Map<SimpleSource, MutableDest>(src);
                Assert.Equal(src.Id, dst.Id);
                Assert.Equal(src.Name, dst.Name);
            }
        }));

        await Task.WhenAll(tasks);
    }

    [Fact]
    public void Mapper_NoRecompileAfterBuild()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSource, MutableDest>().Ignore(d => d.Preserved);
        var mapper = config.BuildMapper();

        var compiled = Assert.IsType<CompiledMapper>(mapper);
        var countAfterBuild = compiled.CompileCount;
        Assert.True(countAfterBuild > 0);

        for (var i = 0; i < 1000; i++)
        {
            var src = new SimpleSource { Id = i, Name = "item" };
            var dst = mapper.Map<SimpleSource, MutableDest>(src);
            Assert.Equal(i, dst.Id);

            var objDst = mapper.Map<MutableDest>(src);
            Assert.Equal(i, objDst.Id);

            var existing = new MutableDest { Preserved = "keep" };
            _ = mapper.Map(src, existing);
            Assert.Equal(i, existing.Id);
        }

        Assert.Equal(countAfterBuild, compiled.CompileCount);

        // Prove the counter is live and genuinely increments whenever MappingCompiler compiles.
        var compiler = new Aster.Mapping.Internal.MappingCompiler(64, compiled.CompileCounter);
        var converters = new Dictionary<Aster.Mapping.Internal.MapKey, Aster.Mapping.Internal.ConverterEntry>
        {
            [new Aster.Mapping.Internal.MapKey(typeof(int), typeof(string))] =
                new Aster.Mapping.Internal.ConverterEntry(typeof(int), typeof(string), (Func<int, string>)(x => x.ToString(System.Globalization.CultureInfo.InvariantCulture))),
        };
        _ = compiler.Compile([], converters);

        Assert.True(compiled.CompileCount > countAfterBuild);
    }
}
