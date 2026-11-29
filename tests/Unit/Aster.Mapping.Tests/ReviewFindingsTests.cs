using System.Collections;
using System.Collections.ObjectModel;

namespace Aster.Mapping.Tests;

public sealed class ReviewFindingsTests
{
    // Finding 1: readonly struct with public parameterized ctor, none satisfiable
    private sealed class AmountOnlySource
    {
        public decimal Amount { get; set; }
    }

    private readonly struct MoneyStruct
    {
        public MoneyStruct(decimal amount, string currency)
        {
            Amount = amount;
            Currency = currency;
        }

        public decimal Amount { get; }
        public string Currency { get; }
    }

    // Finding 2: optional value-type ctor params with = default (Guid, DateTime)
    private sealed class NameOnlySource
    {
        public string Name { get; set; } = string.Empty;
    }

    private sealed class OptionalValueTypeCtorDest
    {
        public OptionalValueTypeCtorDest(string name, Guid correlationId = default, DateTime createdAt = default)
        {
            Name = name;
            CorrelationId = correlationId;
            CreatedAt = createdAt;
        }

        public string Name { get; }
        public Guid CorrelationId { get; }
        public DateTime CreatedAt { get; }
    }

    // Finding 3: destination with both id and Id, ctor only assigns id
    private sealed class DualCaseSource
    {
        public int id { get; set; }
        public int Id { get; set; }
    }

    private sealed class DualCaseDest
    {
        public DualCaseDest(int id)
        {
            this.id = id;
        }

        public int id { get; set; }
        public int Id { get; set; }
    }

    private sealed class LowerOnlySource
    {
        public int id { get; set; }
    }

    // Finding 4: Ignore required member that matches an optional ctor parameter
    private sealed class IdOnlySource
    {
        public int Id { get; set; }
    }

    private sealed class RequiredWithOptionalCtorDest
    {
        public RequiredWithOptionalCtorDest(int id, string code = "default")
        {
            Id = id;
            Code = code;
        }

        public int Id { get; }
        public required string Code { get; set; }
    }

    // Finding 5: source is an inherited interface with diamond hierarchy
    private interface IBaseSource
    {
        int Id { get; }
    }

    private interface ILeftSource : IBaseSource
    {
        string Left { get; }
    }

    private interface IRightSource : IBaseSource
    {
        string Right { get; }
    }

    private interface IDiamondSource : ILeftSource, IRightSource
    {
        string Leaf { get; }
    }

    private sealed class DiamondSourceImpl : IDiamondSource
    {
        public int Id { get; init; }
        public string Left { get; init; } = string.Empty;
        public string Right { get; init; } = string.Empty;
        public string Leaf { get; init; } = string.Empty;
    }

    private sealed class DiamondDest
    {
        public int Id { get; set; }
        public string Left { get; set; } = string.Empty;
        public string Right { get; set; } = string.Empty;
        public string Leaf { get; set; } = string.Empty;
    }

    // Finding 6: enum -> string undefined value (non-nullable and nullable)
    private enum Role
    {
        User = 1,
        Admin = 2,
    }

    private sealed class Box<T>
    {
        public T Value { get; set; } = default!;
    }

    // Finding 8: cyclic graph with MaxDepth=1024
    private sealed class CycleNode
    {
        public CycleNode? Next { get; set; }
    }

    // Finding 10: init-only property with Map(src, dest)
    private sealed class InitOnlyDest
    {
        public int Id { get; init; }
        public string Name { get; set; } = string.Empty;
    }

    private sealed class SimpleSrc
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
    }

    // Finding 11: lying ICollection<T>
    private sealed class LyingCollection<T>(int reportedCount, T[] actualItems) : ICollection<T>
    {
        public int Count => reportedCount;
        public bool IsReadOnly => true;
        public IEnumerator<T> GetEnumerator() => ((IEnumerable<T>)actualItems).GetEnumerator();
        IEnumerator IEnumerable.GetEnumerator() => actualItems.GetEnumerator();
        public void Add(T item) => throw new NotSupportedException();
        public void Clear() => throw new NotSupportedException();
        public bool Contains(T item) => Array.IndexOf(actualItems, item) >= 0;
        public void CopyTo(T[] array, int arrayIndex) => actualItems.CopyTo(array, arrayIndex);
        public bool Remove(T item) => throw new NotSupportedException();
    }

    [Fact]
    public void Finding01_StructWithUnsatisfiablePublicCtor_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<AmountOnlySource, MoneyStruct>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("no suitable public constructor", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public void Finding02_CtorOptionalValueTypeDefault_GuidAndDateTime_Succeeds()
    {
        var config = new MappingConfiguration();
        config.CreateMap<NameOnlySource, OptionalValueTypeCtorDest>();
        var mapper = config.BuildMapper();

        var result = mapper.Map<NameOnlySource, OptionalValueTypeCtorDest>(new NameOnlySource { Name = "Ada" });

        Assert.Equal("Ada", result.Name);
        Assert.Equal(default, result.CorrelationId);
        Assert.Equal(default, result.CreatedAt);
    }

    [Fact]
    public void Finding03_CtorAssignedLowercaseId_DoesNotSkipUppercaseIdProperty()
    {
        var config = new MappingConfiguration();
        config.CreateMap<DualCaseSource, DualCaseDest>();
        var mapper = config.BuildMapper();

        var mapped = mapper.Map<DualCaseSource, DualCaseDest>(new DualCaseSource { id = 11, Id = 22 });
        Assert.Equal(11, mapped.id);
        Assert.Equal(22, mapped.Id);

        // When source only has 'id', destination 'Id' should map via case-insensitive fallback or remain validated,
        // NOT silently stay 0!
        var singleSrcConfig = new MappingConfiguration();
        singleSrcConfig.CreateMap<LowerOnlySource, DualCaseDest>();
        var singleMapper = singleSrcConfig.BuildMapper();
        var singleMapped = singleMapper.Map<LowerOnlySource, DualCaseDest>(new LowerOnlySource { id = 77 });
        Assert.Equal(77, singleMapped.id);
        Assert.Equal(77, singleMapped.Id);
    }

    [Fact]
    public void Finding04_IgnoreRequiredMemberMatchingOptionalCtorParam_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<IdOnlySource, RequiredWithOptionalCtorDest>()
            .Ignore(d => d.Code);

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e =>
            e.Contains("required", StringComparison.OrdinalIgnoreCase)
            && e.Contains("Code", StringComparison.Ordinal));
    }

    [Fact]
    public void Finding05_SourceInheritedInterfaceDiamond_CollectsAllBaseProperties()
    {
        var config = new MappingConfiguration();
        config.CreateMap<IDiamondSource, DiamondDest>();
        var mapper = config.BuildMapper();

        IDiamondSource source = new DiamondSourceImpl
        {
            Id = 9,
            Left = "L",
            Right = "R",
            Leaf = "F",
        };

        var dest = mapper.Map<IDiamondSource, DiamondDest>(source);
        Assert.Equal(9, dest.Id);
        Assert.Equal("L", dest.Left);
        Assert.Equal("R", dest.Right);
        Assert.Equal("F", dest.Leaf);
    }

    [Fact]
    public void Finding06_EnumToString_UndefinedValue_ThrowsMappingExceptionWithoutValue()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<Role>, Box<string>>();
        config.CreateMap<Box<Role?>, Box<string?>>();
        var mapper = config.BuildMapper();

        Assert.Equal("Admin", mapper.Map<Box<Role>, Box<string>>(new Box<Role> { Value = Role.Admin }).Value);
        Assert.Null(mapper.Map<Box<Role?>, Box<string?>>(new Box<Role?> { Value = null }).Value);
        Assert.Equal("User", mapper.Map<Box<Role?>, Box<string?>>(new Box<Role?> { Value = Role.User }).Value);

        const int badValue = 987654;
        var ex1 = Assert.Throws<MappingException>(() =>
            mapper.Map<Box<Role>, Box<string>>(new Box<Role> { Value = (Role)badValue }));
        Assert.DoesNotContain("987654", ex1.Message, StringComparison.Ordinal);
        Assert.Null(ex1.InnerException);

        var ex2 = Assert.Throws<MappingException>(() =>
            mapper.Map<Box<Role?>, Box<string?>>(new Box<Role?> { Value = (Role)badValue }));
        Assert.DoesNotContain("987654", ex2.Message, StringComparison.Ordinal);
        Assert.Null(ex2.InnerException);
    }

    [Fact]
    public void Finding07_UnsupportedSameTypeCollections_ReportConfigErrorUnlessConverterRegistered()
    {
        var hashSetConfig = new MappingConfiguration();
        hashSetConfig.CreateMap<Box<HashSet<int>>, Box<HashSet<int>>>();
        Assert.Throws<MappingConfigurationException>(() => hashSetConfig.BuildMapper());

        var dictConfig = new MappingConfiguration();
        dictConfig.CreateMap<Box<Dictionary<string, int>>, Box<Dictionary<string, int>>>();
        Assert.Throws<MappingConfigurationException>(() => dictConfig.BuildMapper());

        var collectionConfig = new MappingConfiguration();
        collectionConfig.CreateMap<Box<Collection<int>>, Box<Collection<int>>>();
        Assert.Throws<MappingConfigurationException>(() => collectionConfig.BuildMapper());

        // With explicit converter, HashSet<int> -> HashSet<int> works cleanly.
        var withConverter = new MappingConfiguration();
        withConverter.AddConverter<HashSet<int>, HashSet<int>>(s => [.. s]);
        withConverter.CreateMap<Box<HashSet<int>>, Box<HashSet<int>>>();
        var mapper = withConverter.BuildMapper();
        var srcSet = new HashSet<int> { 1, 2 };
        var mapped = mapper.Map<Box<HashSet<int>>, Box<HashSet<int>>>(new Box<HashSet<int>> { Value = srcSet });
        Assert.NotSame(srcSet, mapped.Value);
        Assert.Equal(srcSet, mapped.Value);
    }

    [Fact]
    public void Finding08_MaxDepth_BoundedTo1024_AndCyclicGraphDoesNotStackOverflow()
    {
        var config = new MappingConfiguration();
        Assert.Throws<ArgumentOutOfRangeException>(() => config.MaxDepth = 1025);
        Assert.Throws<ArgumentOutOfRangeException>(() => config.MaxDepth = int.MaxValue);

        config.MaxDepth = 1024;
        Assert.Equal(1024, config.MaxDepth);

        config.CreateMap<CycleNode, CycleNode>();
        var mapper = config.BuildMapper();

        var cycle = new CycleNode();
        cycle.Next = cycle;

        Assert.Throws<MappingException>(() => mapper.Map<CycleNode, CycleNode>(cycle));
    }

    [Fact]
    public void Finding10_MapIntoExisting_InitOnlyProperty_ThrowsUnlessIgnored()
    {
        var config = new MappingConfiguration();
        config.CreateMap<SimpleSrc, InitOnlyDest>();
        var mapper = config.BuildMapper();

        var created = mapper.Map<SimpleSrc, InitOnlyDest>(new SimpleSrc { Id = 1, Name = "ok" });
        Assert.Equal(1, created.Id);

        Assert.Throws<MappingException>(() =>
            mapper.Map(new SimpleSrc { Id = 2, Name = "updated" }, created));

        // When init-only property is Ignored, Map(src, dest) succeeds and preserves existing Id.
        var ignoredConfig = new MappingConfiguration();
        ignoredConfig.CreateMap<SimpleSrc, InitOnlyDest>().Ignore(d => d.Id);
        var ignoredMapper = ignoredConfig.BuildMapper();

        var existing = new InitOnlyDest { Id = 99, Name = "old" };
        var returned = ignoredMapper.Map(new SimpleSrc { Id = 2, Name = "new" }, existing);
        Assert.Same(existing, returned);
        Assert.Equal(99, existing.Id);
        Assert.Equal("new", existing.Name);
    }

    [Fact]
    public void Finding11_Collection_LyingCount_DoesNotThrowIndexOutOfRangeOrOom()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<ICollection<int>>, Box<int[]>>();
        config.CreateMap<Box<ICollection<int>>, Box<List<int>>>();
        var mapper = config.BuildMapper();

        // Count smaller than actual yielded items (2 vs 5)
        var moreItems = new LyingCollection<int>(reportedCount: 2, [1, 2, 3, 4, 5]);
        Assert.Equal([1, 2, 3, 4, 5], mapper.Map<Box<ICollection<int>>, Box<int[]>>(new Box<ICollection<int>> { Value = moreItems }).Value);
        Assert.Equal([1, 2, 3, 4, 5], mapper.Map<Box<ICollection<int>>, Box<List<int>>>(new Box<ICollection<int>> { Value = moreItems }).Value);

        // Count larger than actual yielded items (5 vs 2)
        var fewerItems = new LyingCollection<int>(reportedCount: 5, [10, 20]);
        Assert.Equal([10, 20], mapper.Map<Box<ICollection<int>>, Box<int[]>>(new Box<ICollection<int>> { Value = fewerItems }).Value);
        Assert.Equal([10, 20], mapper.Map<Box<ICollection<int>>, Box<List<int>>>(new Box<ICollection<int>> { Value = fewerItems }).Value);

        // Absurdly huge Count (> 1_000_000) with only 3 actual items
        var hugeCount = new LyingCollection<int>(reportedCount: 500_000_000, [7, 8, 9]);
        Assert.Equal([7, 8, 9], mapper.Map<Box<ICollection<int>>, Box<int[]>>(new Box<ICollection<int>> { Value = hugeCount }).Value);
        Assert.Equal([7, 8, 9], mapper.Map<Box<ICollection<int>>, Box<List<int>>>(new Box<ICollection<int>> { Value = hugeCount }).Value);
    }

#pragma warning disable CA1069
    private enum DuplicateValueEnum
    {
        First = 1,
        Alias = 1,
    }
#pragma warning restore CA1069

    private enum TargetAliasEnum
    {
        First = 10,
        Alias = 20,
    }

    [Fact]
    public void Finding13_DuplicateEnumValues_UseFirstDeclaredName()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<DuplicateValueEnum>, Box<string>>();
        config.CreateMap<Box<DuplicateValueEnum>, Box<TargetAliasEnum>>();
        var mapper = config.BuildMapper();

        Assert.Equal("First", mapper.Map<Box<DuplicateValueEnum>, Box<string>>(new Box<DuplicateValueEnum> { Value = DuplicateValueEnum.Alias }).Value);
        Assert.Equal(TargetAliasEnum.First, mapper.Map<Box<DuplicateValueEnum>, Box<TargetAliasEnum>>(new Box<DuplicateValueEnum> { Value = DuplicateValueEnum.Alias }).Value);
    }

    [Flags]
    private enum Permissions
    {
        None = 0,
        Read = 1,
        Write = 2,
    }

    private sealed class OptionalTypedDefaultsDest
    {
        public OptionalTypedDefaultsDest(
            string name,
            Role role = Role.Admin,
            Role? nullableRole = Role.Admin,
            decimal rate = 1.5m,
            decimal? nullableRate = 2.25m)
        {
            Name = name;
            Role = role;
            NullableRole = nullableRole;
            Rate = rate;
            NullableRate = nullableRate;
        }

        public string Name { get; }
        public Role Role { get; }
        public Role? NullableRole { get; }
        public decimal Rate { get; }
        public decimal? NullableRate { get; }
    }

    [Fact]
    public void Fix2_FlagsEnumToString_ReportsConfigError_AndWorksWithExplicitConverter()
    {
        var invalidConfig = new MappingConfiguration();
        invalidConfig.CreateMap<Box<Permissions>, Box<string>>();

        var ex = Assert.Throws<MappingConfigurationException>(() => invalidConfig.BuildMapper());
        Assert.Contains(ex.Errors, e =>
            e.Contains("Flags", StringComparison.OrdinalIgnoreCase)
            && e.Contains("converter", StringComparison.OrdinalIgnoreCase));

        var validConfig = new MappingConfiguration();
        validConfig.AddConverter<Permissions, string>(p => p.ToString());
        validConfig.CreateMap<Box<Permissions>, Box<string>>();
        var mapper = validConfig.BuildMapper();

        var mapped = mapper.Map<Box<Permissions>, Box<string>>(
            new Box<Permissions> { Value = Permissions.Read | Permissions.Write });
        Assert.Equal("Read, Write", mapped.Value);
    }

    [Fact]
    public void Fix2_CtorOptionalEnumNullableEnumAndDecimalDefaults_MapToDefaultValues()
    {
        var config = new MappingConfiguration();
        config.CreateMap<NameOnlySource, OptionalTypedDefaultsDest>();
        var mapper = config.BuildMapper();

        var result = mapper.Map<NameOnlySource, OptionalTypedDefaultsDest>(new NameOnlySource { Name = "Grace" });
        Assert.Equal("Grace", result.Name);
        Assert.Equal(Role.Admin, result.Role);
        Assert.Equal(Role.Admin, result.NullableRole);
        Assert.Equal(1.5m, result.Rate);
        Assert.Equal(2.25m, result.NullableRate);
    }
}
