using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mapping.Tests;

public sealed class ConfigurationAndBuildTests
{
    private sealed class SourceA
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    private sealed class DestUnmapped
    {
        public int Id { get; set; }
        public string MissingOne { get; set; } = string.Empty;
        public string MissingTwo { get; set; } = string.Empty;
    }

    private sealed class DestWithNested
    {
        public SourceA Child { get; set; } = new();
    }

    private sealed class DestWithRequiredProp
    {
        public required string Code { get; init; }
        public int Id { get; set; }
    }

    private sealed class DestWithRequiredCtor
    {
        public DestWithRequiredCtor(int id, string name)
        {
            Id = id;
            Name = name;
        }

        public int Id { get; }
        public string Name { get; }
    }

    [Fact]
    public void BuildMapper_MultipleErrors_AllReportedInOneException()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SourceA, DestUnmapped>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Equal(2, ex.Errors.Count);
        Assert.Contains(ex.Errors, e => e.Contains("MissingOne", StringComparison.Ordinal));
        Assert.Contains(ex.Errors, e => e.Contains("MissingTwo", StringComparison.Ordinal));
    }

    [Fact]
    public void BuildMapper_UnmappedDestinationMember_ErrorMessageMatchesFormat()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SourceA, DestUnmapped>()
            .Ignore(d => d.MissingTwo);

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        var error = Assert.Single(ex.Errors);
        Assert.Contains("->", error, StringComparison.Ordinal);
        Assert.Contains("SourceA", error, StringComparison.Ordinal);
        Assert.Contains("DestUnmapped", error, StringComparison.Ordinal);
        Assert.Contains(": destination member 'MissingOne' is not mapped", error, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildMapper_CalledTwice_Throws()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SourceA, SourceA>();
        _ = config.BuildMapper();

        Assert.Throws<InvalidOperationException>(() => config.BuildMapper());
    }

    [Fact]
    public void CreateMap_Duplicate_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SourceA, SourceA>();
        config.CreateMap<SourceA, SourceA>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("Duplicate", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public void ForMember_DuplicateMember_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SourceA, SourceA>()
            .ForMember(d => d.Name, o => o.MapFrom(s => s.Name))
            .ForMember(d => d.Name, o => o.MapFrom(s => s.Name));

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("Name", StringComparison.Ordinal));
    }

    [Fact]
    public void ForMember_ThenIgnoreSameMember_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SourceA, SourceA>()
            .ForMember(d => d.Name, o => o.MapFrom(s => s.Name))
            .Ignore(d => d.Name);

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("Name", StringComparison.Ordinal));
    }

    [Fact]
    public void ForMember_NestedMemberExpression_ThrowsArgumentExceptionImmediately()
    {
        var config = new MappingConfiguration();
        var expr = config.CreateMap<SourceA, DestWithNested>();

        Assert.Throws<ArgumentException>(() =>
            expr.ForMember(d => d.Child.Name, o => o.MapFrom(s => s.Name)));

        Assert.Throws<ArgumentException>(() =>
            expr.Ignore(d => d.Child.Name));
    }

    [Fact]
    public void Ignore_RequiredCtorParameterOrRequiredMember_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SourceA, DestWithRequiredProp>()
            .Ignore(d => d.Code);
        config.CreateMap<SourceA, DestWithRequiredCtor>()
            .Ignore(d => d.Name);

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("Code", StringComparison.Ordinal));
        Assert.Contains(ex.Errors, e => e.Contains("Name", StringComparison.Ordinal));
    }

    [Fact]
    public void AddAsterMapping_RegistersSingleton_AndThrowsConfigErrorsEagerly()
    {
        var badServices = new ServiceCollection();
        Assert.Throws<MappingConfigurationException>(() =>
            badServices.AddAsterMapping(cfg => cfg.CreateMap<SourceA, DestUnmapped>()));

        var services = new ServiceCollection();
        services.AddAsterMapping(cfg => cfg.CreateMap<SourceA, SourceA>());

        using var provider = services.BuildServiceProvider();
        var first = provider.GetRequiredService<IMapper>();
        var second = provider.GetRequiredService<IMapper>();
        Assert.Same(first, second);

        var mapped = first.Map<SourceA, SourceA>(new SourceA { Id = 7, Name = "ok" });
        Assert.Equal(7, mapped.Id);
        Assert.Equal("ok", mapped.Name);
    }

    [Fact]
    public void AddAsterMapping_NullArguments_ThrowArgumentNull()
    {
        IServiceCollection? nullServices = null;
        Assert.Throws<ArgumentNullException>(() => nullServices!.AddAsterMapping(_ => { }));

        var services = new ServiceCollection();
        Assert.Throws<ArgumentNullException>(() => services.AddAsterMapping(null!));
    }
}
