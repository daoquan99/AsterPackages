using System.Collections;

namespace Aster.Mapping.Tests;

public sealed class CollectionMappingTests
{
    private sealed class Box<T>
    {
        public T Value { get; set; } = default!;
    }

    private sealed class CountingEnumerable<T>(IEnumerable<T> inner) : IEnumerable<T>
    {
        public int EnumerationCount { get; private set; }

        public IEnumerator<T> GetEnumerator()
        {
            EnumerationCount++;
            return inner.GetEnumerator();
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private sealed class AllShapesSource
    {
        public IEnumerable<int> ToArray { get; set; } = [];
        public IEnumerable<int> ToList { get; set; } = [];
        public IEnumerable<int> ToIList { get; set; } = [];
        public IEnumerable<int> ToICollection { get; set; } = [];
        public IEnumerable<int> ToIEnumerable { get; set; } = [];
        public IEnumerable<int> ToIReadOnlyList { get; set; } = [];
        public IEnumerable<int> ToIReadOnlyCollection { get; set; } = [];
    }

    private sealed class AllShapesDest
    {
        public long[] ToArray { get; set; } = [];
        public List<long> ToList { get; set; } = [];
        public IList<long> ToIList { get; set; } = [];
        public ICollection<long> ToICollection { get; set; } = [];
        public IEnumerable<long> ToIEnumerable { get; set; } = [];
        public IReadOnlyList<long> ToIReadOnlyList { get; set; } = [];
        public IReadOnlyCollection<long> ToIReadOnlyCollection { get; set; } = [];
    }

    [Fact]
    public void Collection_NullSource_NullDestination()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<List<int>?>, Box<int[]?>>();
        var mapper = config.BuildMapper();

        var mapped = mapper.Map<Box<List<int>?>, Box<int[]?>>(new Box<List<int>?> { Value = null });
        Assert.Null(mapped.Value);
    }

    [Fact]
    public void Collection_NullElement_ToReferenceType_Null()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<List<string?>>, Box<string?[]>>();
        var mapper = config.BuildMapper();

        var mapped = mapper.Map<Box<List<string?>>, Box<string?[]>>(
            new Box<List<string?>> { Value = ["a", null, "b"] });

        IEnumerable<string?> expected = ["a", null, "b"];
        Assert.Equal(expected, mapped.Value);
    }

    [Fact]
    public void Collection_NullElement_ToNonNullableValueType_ThrowsMappingException()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<List<int?>>, Box<List<int>>>();
        var mapper = config.BuildMapper();

        Assert.Throws<MappingException>(() =>
            mapper.Map<Box<List<int?>>, Box<List<int>>>(new Box<List<int?>> { Value = [1, null, 3] }));
    }

    [Fact]
    public void Collection_AllTargetShapes()
    {
        var config = new MappingConfiguration();
        config.CreateMap<AllShapesSource, AllShapesDest>();
        var mapper = config.BuildMapper();

        int[] input = [1, 2, 3];
        var mapped = mapper.Map<AllShapesSource, AllShapesDest>(new AllShapesSource
        {
            ToArray = input,
            ToList = input,
            ToIList = input,
            ToICollection = input,
            ToIEnumerable = input,
            ToIReadOnlyList = input,
            ToIReadOnlyCollection = input,
        });

        long[] expected = [1L, 2L, 3L];
        Assert.Equal(expected, mapped.ToArray);
        Assert.Equal(expected, mapped.ToList);
        Assert.Equal(expected, mapped.ToIList);
        Assert.Equal(expected, mapped.ToICollection);
        Assert.Equal(expected, mapped.ToIEnumerable);
        Assert.Equal(expected, mapped.ToIReadOnlyList);
        Assert.Equal(expected, mapped.ToIReadOnlyCollection);
    }

    [Fact]
    public void Collection_CreatesNewInstance_NotSameReference()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<List<int>>, Box<List<int>>>();
        var mapper = config.BuildMapper();

        var sourceList = new List<int> { 1, 2, 3 };
        var mapped = mapper.Map<Box<List<int>>, Box<List<int>>>(new Box<List<int>> { Value = sourceList });

        Assert.NotSame(sourceList, mapped.Value);
        Assert.Equal(sourceList, mapped.Value);
    }

    [Fact]
    public void Collection_String_IsNotTreatedAsCollection()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<string>, Box<char[]>>();

        Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());

        var sameStringConfig = new MappingConfiguration();
        sameStringConfig.CreateMap<Box<string>, Box<string>>();
        var mapper = sameStringConfig.BuildMapper();
        var s = "hello";
        var mapped = mapper.Map<Box<string>, Box<string>>(new Box<string> { Value = s });
        Assert.Same(s, mapped.Value);
    }

    [Fact]
    public void Collection_SourceEnumeratedOnce()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<IEnumerable<int>>, Box<int[]>>();
        config.CreateMap<Box<IEnumerable<int>>, Box<List<int>>>();
        var mapper = config.BuildMapper();

        var countingForArray = new CountingEnumerable<int>([10, 20, 30]);
        var arrResult = mapper.Map<Box<IEnumerable<int>>, Box<int[]>>(new Box<IEnumerable<int>> { Value = countingForArray });
        Assert.Equal(1, countingForArray.EnumerationCount);
        Assert.Equal([10, 20, 30], arrResult.Value);

        var countingForList = new CountingEnumerable<int>([40, 50]);
        var listResult = mapper.Map<Box<IEnumerable<int>>, Box<List<int>>>(new Box<IEnumerable<int>> { Value = countingForList });
        Assert.Equal(1, countingForList.EnumerationCount);
        Assert.Equal([40, 50], listResult.Value);
    }
}
