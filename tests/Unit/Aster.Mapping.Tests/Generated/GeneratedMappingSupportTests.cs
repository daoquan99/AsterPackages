namespace Aster.Mapping.Tests.Generated;

/// <summary>
/// <see cref="GeneratedMappingSupport"/> helpers produce the same exception type and message as the runtime compiler
/// and never include raw values (tech-design-p6-p9 §5.4).
/// </summary>
public sealed class GeneratedMappingSupportTests
{
    public enum Color
    {
        Red,
        Green,
    }

    public sealed class Holder
    {
        public int? Value { get; set; }
        public Color Color { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    public sealed class IntHolder
    {
        public int Value { get; set; }
        public string Color { get; set; } = string.Empty;
        public Color Name { get; set; }
    }

    [Fact]
    public void Messages_MatchRuntimeCompiler()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Holder, IntHolder>();
        var mapper = config.BuildMapper();

        var nullEx = Assert.Throws<MappingException>(() => mapper.Map<Holder, IntHolder>(new Holder { Value = null, Name = "Red" }));
        Assert.Equal(GeneratedMappingSupport.NullToNonNullable("System.Int32?", "System.Int32", "Value").Message, nullEx.Message);

        var undefinedEx = Assert.Throws<MappingException>(() =>
            mapper.Map<Holder, IntHolder>(new Holder { Value = 1, Color = (Color)42, Name = "Red" }));
        Assert.Equal(GeneratedMappingSupport.UndefinedEnumValue(typeof(Color).FullName!).Message, undefinedEx.Message);

        var invalidEx = Assert.Throws<MappingException>(() =>
            mapper.Map<Holder, IntHolder>(new Holder { Value = 1, Name = "secret-input" }));
        Assert.Equal(GeneratedMappingSupport.InvalidEnumName(typeof(Color).FullName!).Message, invalidEx.Message);
        Assert.DoesNotContain("secret-input", invalidEx.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void CheckDepth_ThrowsOnlyAboveMaxDepth()
    {
        GeneratedMappingSupport.CheckDepth(0, 1);
        GeneratedMappingSupport.CheckDepth(1, 1);
        var ex = Assert.Throws<MappingException>(() => GeneratedMappingSupport.CheckDepth(2, 1));
        Assert.StartsWith("Maximum mapping depth (1) exceeded", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ComputeFingerprint_DeterministicAndShapeSensitive()
    {
        var a = GeneratedMappingSupport.ComputeFingerprint(typeof(Holder), typeof(IntHolder));
        var b = GeneratedMappingSupport.ComputeFingerprint(typeof(Holder), typeof(IntHolder));
        Assert.Equal(a, b);
        Assert.StartsWith("v2|", a, StringComparison.Ordinal);
        Assert.Equal(
            $"v2|{typeof(Holder).FullName}{{Color:{typeof(Color).FullName}:rw;Name:System.String:rw;Value:System.Int32?:rw}}{{()}}"
            + $"|{typeof(IntHolder).FullName}{{Color:System.String:rw;Name:{typeof(Color).FullName}:rw;Value:System.Int32:rw}}{{()}}"
            + $"|{{{typeof(Color).FullName}=Red:0,Green:1}}",
            a);
        Assert.NotEqual(a, GeneratedMappingSupport.ComputeFingerprint(typeof(IntHolder), typeof(Holder)));
        Assert.Throws<ArgumentNullException>(() => GeneratedMappingSupport.ComputeFingerprint(null!, typeof(Holder)));
    }

    public enum Level : byte
    {
        Low = 1,
        High = 200,
    }

    [Flags]
    public enum Perm : long
    {
        None = 0,
        Read = 1,
        Write = 1L << 40,
    }

    public enum Unused
    {
        A,
    }

    public sealed class EnumShapes
    {
        public EnumShapes(Unused? viaCtor = null)
        {
        }

        public Level? MaybeLevel { get; set; }
        public List<Perm[]> Perms { get; set; } = [];
        public Dictionary<string, KeyValuePair<int, Level>> Nested { get; set; } = [];
    }

    [Fact]
    public void ComputeFingerprint_V2_ListsReachableEnumsWithValues()
    {
        var fp = GeneratedMappingSupport.ComputeFingerprint(typeof(EnumShapes), typeof(Holder));
        var enums = fp[(fp.LastIndexOf("|{", StringComparison.Ordinal) + 2)..^1].Split(';');
        Assert.Equal(
            new[]
            {
                $"{typeof(Color).FullName}=Red:0,Green:1",
                $"{typeof(Level).FullName}=Low:1,High:200",
                $"{typeof(Perm).FullName}[F]=None:0,Read:1,Write:1099511627776",
                $"{typeof(Unused).FullName}=A:0",
            }.OrderBy(s => s, StringComparer.Ordinal),
            enums);
    }

    public sealed record Positional(int Id, string? Name = null)
    {
        public required string Code { get; init; }

        public string ReadOnly => Code;
    }

    [Fact]
    public void ComputeFingerprint_RecordsInitRequiredDefaultsAndReadOnly()
    {
        var fp = GeneratedMappingSupport.ComputeFingerprint(typeof(Positional), typeof(Positional));
        var describe = $"{typeof(Positional).FullName}{{Code:System.String:rwiq;Id:System.Int32:rwi;Name:System.String:rwi;ReadOnly:System.String:r}}{{(System.Int32,System.String=)}}";
        Assert.Equal($"v2|{describe}|{describe}|{{}}", fp);
    }
}
