using Aster.Mapping.Internal;

namespace Aster.Mapping.Tests.Generated;

/// <summary>
/// Runtime side of tech-design-p6-p9 §R1.8/§R1.9: ASCII-only case-insensitive member matching and first-declared enum
/// alias names (metadata order). The generator side lives in Aster.Mapping.SourceGenerator.Tests / ParityTests.
/// </summary>
public sealed class NameMatchAndEnumAliasTests
{
    public sealed class AsciiSource
    {
        public string customerName { get; set; } = string.Empty;
        public int ORDERID { get; set; }
    }

    public sealed class AsciiDest
    {
        public string CustomerName { get; set; } = string.Empty;
        public int OrderId { get; set; }
    }

    public sealed class UmlautSource
    {
        public string Äpfel { get; set; } = string.Empty;
    }

    public sealed class UmlautDest
    {
        public string äpfel { get; set; } = string.Empty;
    }

    public sealed class DotlessSource
    {
        public string ıd { get; set; } = string.Empty;
    }

    public sealed class DottedDest
    {
        public string ID { get; set; } = string.Empty;
    }

    public sealed class TurkishCapitalSource
    {
        public string İtem { get; set; } = string.Empty;
    }

    public sealed class TurkishCapitalDest
    {
        public string item { get; set; } = string.Empty;
    }

    public sealed class SharpSSource
    {
        public string Straße { get; set; } = string.Empty;
    }

    public sealed class SharpSDest
    {
        public string STRASSE { get; set; } = string.Empty;
    }

    public sealed class LigatureSource
    {
        public string ﬁle { get; set; } = string.Empty;
    }

    public sealed class LigatureDest
    {
        public string File { get; set; } = string.Empty;
    }

    public sealed class ExactNonAsciiSource
    {
        public string Straße { get; set; } = string.Empty;
        public string İtem { get; set; } = string.Empty;
    }

    public sealed class ExactNonAsciiDest
    {
        public string straße { get; set; } = string.Empty;
        public string İTEM { get; set; } = string.Empty;
    }

    public sealed class CtorAsciiDest
    {
        public CtorAsciiDest(string customername, int orderid)
        {
            CustomerName = customername;
            OrderId = orderid;
        }

        public string CustomerName { get; }

        public int OrderId { get; }
    }

    public sealed class CtorNonAsciiDest
    {
        public CtorNonAsciiDest(string äpfel)
        {
            Value = äpfel;
        }

        public string Value { get; }
    }

#pragma warning disable CA1069 // Aliased values are the point of this fixture.
    public enum AliasSource
    {
        Second = 2,
        Deuxième = 2,
        First = 1,
        Premier = 1,
        Zero = 0,
    }
#pragma warning restore CA1069

    public enum AliasDest
    {
        Zero,
        First,
        Premier,
        Second,
        Deuxième,
    }

    public sealed class AliasHolderSource
    {
        public AliasSource Value { get; set; }
    }

    public sealed class AliasHolderDest
    {
        public AliasDest Value { get; set; }
    }

    public sealed class AliasStringDest
    {
        public string Value { get; set; } = string.Empty;
    }

    [Fact]
    public void NameMatch_AsciiCaseInsensitive_Runtime()
    {
        var config = new MappingConfiguration();
        config.CreateMap<AsciiSource, AsciiDest>();
        config.CreateMap<AsciiSource, CtorAsciiDest>();
        var mapper = config.BuildMapper();

        var source = new AsciiSource { customerName = "Ada", ORDERID = 42 };
        var mapped = mapper.Map<AsciiSource, AsciiDest>(source);
        Assert.Equal("Ada", mapped.CustomerName);
        Assert.Equal(42, mapped.OrderId);

        var viaCtor = mapper.Map<AsciiSource, CtorAsciiDest>(source);
        Assert.Equal("Ada", viaCtor.CustomerName);
        Assert.Equal(42, viaCtor.OrderId);
    }

    [Theory]
    [InlineData(typeof(UmlautSource), typeof(UmlautDest), "äpfel")]
    [InlineData(typeof(DotlessSource), typeof(DottedDest), "ID")]
    [InlineData(typeof(TurkishCapitalSource), typeof(TurkishCapitalDest), "item")]
    [InlineData(typeof(SharpSSource), typeof(SharpSDest), "STRASSE")]
    [InlineData(typeof(LigatureSource), typeof(LigatureDest), "File")]
    public void NameMatch_NonAscii_ExactOnly_Runtime(Type source, Type destination, string unmappedMember)
    {
        var config = new MappingConfiguration();
        typeof(MappingConfiguration).GetMethod(nameof(MappingConfiguration.CreateMap))!
            .MakeGenericMethod(source, destination)
            .Invoke(config, null);

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains($"destination member '{unmappedMember}' is not mapped", StringComparison.Ordinal));
    }

    [Fact]
    public void NameMatch_NonAscii_OnlyAsciiLettersFold_Runtime()
    {
        // 'Straße' -> 'straße' differs only in ASCII 'S'/'s'; 'İtem' -> 'İTEM' differs only in ASCII letters after 'İ'.
        var config = new MappingConfiguration();
        config.CreateMap<ExactNonAsciiSource, ExactNonAsciiDest>();
        var mapped = config.BuildMapper().Map<ExactNonAsciiSource, ExactNonAsciiDest>(
            new ExactNonAsciiSource { Straße = "road", İtem = "thing" });
        Assert.Equal("road", mapped.straße);
        Assert.Equal("thing", mapped.İTEM);
    }

    [Fact]
    public void NameMatch_NonAscii_ConstructorParameter_ExactOnly_Runtime()
    {
        var config = new MappingConfiguration();
        config.CreateMap<UmlautSource, CtorNonAsciiDest>();
        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("no suitable public constructor", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("abc", "ABC", true)]
    [InlineData("Id", "iD", true)]
    [InlineData("a_1", "A_1", true)]
    [InlineData("@", "`", false)]
    [InlineData("[", "{", false)]
    [InlineData("ä", "Ä", false)]
    [InlineData("ı", "I", false)]
    [InlineData("i", "İ", false)]
    [InlineData("ß", "ẞ", false)]
    [InlineData("ﬁ", "FI", false)]
    [InlineData("ab", "abc", false)]
    [InlineData("Straße", "STRAßE", true)]
    public void AsciiNameComparer_Table(string left, string right, bool expected)
    {
        Assert.Equal(expected, AsciiNameComparer.EqualsIgnoreAsciiCase(left, right));
        Assert.Equal(expected, AsciiNameComparer.EqualsIgnoreAsciiCase(right, left));
    }

    [Fact]
    public void EnumAlias_FirstDeclaredWins_Runtime()
    {
        var config = new MappingConfiguration();
        config.CreateMap<AliasHolderSource, AliasHolderDest>();
        config.CreateMap<AliasHolderSource, AliasStringDest>();
        var mapper = config.BuildMapper();

        Assert.Equal(AliasDest.Second, mapper.Map<AliasHolderSource, AliasHolderDest>(new() { Value = AliasSource.Deuxième }).Value);
        Assert.Equal(AliasDest.First, mapper.Map<AliasHolderSource, AliasHolderDest>(new() { Value = AliasSource.Premier }).Value);
        Assert.Equal(AliasDest.Zero, mapper.Map<AliasHolderSource, AliasHolderDest>(new() { Value = AliasSource.Zero }).Value);
        Assert.Equal("Second", mapper.Map<AliasHolderSource, AliasStringDest>(new() { Value = AliasSource.Deuxième }).Value);
        Assert.Equal("First", mapper.Map<AliasHolderSource, AliasStringDest>(new() { Value = AliasSource.Premier }).Value);
    }

    [Fact]
    public void EnumFields_SortedByMetadataToken()
    {
        var names = MappingCompiler.GetEnumFieldsInMetadataOrder(typeof(AliasSource)).Select(f => f.Name).ToArray();
        Assert.Equal(["Second", "Deuxième", "First", "Premier", "Zero"], names);
    }
}
