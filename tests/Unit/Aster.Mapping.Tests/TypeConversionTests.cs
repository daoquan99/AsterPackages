namespace Aster.Mapping.Tests;

public sealed class TypeConversionTests
{
    private sealed class Box<T>
    {
        public T Value { get; set; } = default!;
    }

    private enum SourceRole
    {
        User = 1,
        Admin = 2,
    }

    private enum TargetRoleSuperset
    {
        Guest = 0,
        User = 10,
        Admin = 20,
    }

    private enum TargetRoleMissing
    {
        User = 1,
    }

    [Flags]
    private enum FlagsRole
    {
        None = 0,
        Read = 1,
        Write = 2,
    }

    [Flags]
    private enum TargetFlagsRole
    {
        None = 0,
        Read = 1,
        Write = 2,
    }

    public static TheoryData<Type, Type, object, object> LosslessNumericPairs() => new()
    {
        // sbyte -> short, int, long, float, double, decimal
        { typeof(sbyte), typeof(short), (sbyte)-5, (short)-5 },
        { typeof(sbyte), typeof(int), (sbyte)-5, -5 },
        { typeof(sbyte), typeof(long), (sbyte)-5, -5L },
        { typeof(sbyte), typeof(float), (sbyte)-5, -5f },
        { typeof(sbyte), typeof(double), (sbyte)-5, -5d },
        { typeof(sbyte), typeof(decimal), (sbyte)-5, -5m },

        // byte -> short, ushort, int, uint, long, ulong, float, double, decimal
        { typeof(byte), typeof(short), (byte)12, (short)12 },
        { typeof(byte), typeof(ushort), (byte)12, (ushort)12 },
        { typeof(byte), typeof(int), (byte)12, 12 },
        { typeof(byte), typeof(uint), (byte)12, 12u },
        { typeof(byte), typeof(long), (byte)12, 12L },
        { typeof(byte), typeof(ulong), (byte)12, 12ul },
        { typeof(byte), typeof(float), (byte)12, 12f },
        { typeof(byte), typeof(double), (byte)12, 12d },
        { typeof(byte), typeof(decimal), (byte)12, 12m },

        // short -> int, long, float, double, decimal
        { typeof(short), typeof(int), (short)-120, -120 },
        { typeof(short), typeof(long), (short)-120, -120L },
        { typeof(short), typeof(float), (short)-120, -120f },
        { typeof(short), typeof(double), (short)-120, -120d },
        { typeof(short), typeof(decimal), (short)-120, -120m },

        // ushort -> int, uint, long, ulong, float, double, decimal
        { typeof(ushort), typeof(int), (ushort)500, 500 },
        { typeof(ushort), typeof(uint), (ushort)500, 500u },
        { typeof(ushort), typeof(long), (ushort)500, 500L },
        { typeof(ushort), typeof(ulong), (ushort)500, 500ul },
        { typeof(ushort), typeof(float), (ushort)500, 500f },
        { typeof(ushort), typeof(double), (ushort)500, 500d },
        { typeof(ushort), typeof(decimal), (ushort)500, 500m },

        // int -> long, double, decimal
        { typeof(int), typeof(long), 123456, 123456L },
        { typeof(int), typeof(double), 123456, 123456d },
        { typeof(int), typeof(decimal), 123456, 123456m },

        // uint -> long, ulong, double, decimal
        { typeof(uint), typeof(long), 123456u, 123456L },
        { typeof(uint), typeof(ulong), 123456u, 123456ul },
        { typeof(uint), typeof(double), 123456u, 123456d },
        { typeof(uint), typeof(decimal), 123456u, 123456m },

        // long -> decimal
        { typeof(long), typeof(decimal), 9876543210L, 9876543210m },

        // ulong -> decimal
        { typeof(ulong), typeof(decimal), 9876543210ul, 9876543210m },

        // char -> ushort, int, uint, long, ulong, float, double, decimal
        { typeof(char), typeof(ushort), 'A', (ushort)65 },
        { typeof(char), typeof(int), 'A', 65 },
        { typeof(char), typeof(uint), 'A', 65u },
        { typeof(char), typeof(long), 'A', 65L },
        { typeof(char), typeof(ulong), 'A', 65ul },
        { typeof(char), typeof(float), 'A', 65f },
        { typeof(char), typeof(double), 'A', 65d },
        { typeof(char), typeof(decimal), 'A', 65m },

        // float -> double
        { typeof(float), typeof(double), 1.5f, 1.5d },
    };

    [Theory]
    [MemberData(nameof(LosslessNumericPairs))]
    public void Numeric_LosslessAllowList_Allowed(Type sourceType, Type destType, object input, object expected)
    {
        var srcBoxType = typeof(Box<>).MakeGenericType(sourceType);
        var dstBoxType = typeof(Box<>).MakeGenericType(destType);

        var config = new MappingConfiguration();
        typeof(MappingConfiguration)
            .GetMethod(nameof(MappingConfiguration.CreateMap))!
            .MakeGenericMethod(srcBoxType, dstBoxType)
            .Invoke(config, null);

        var mapper = config.BuildMapper();

        var srcBox = Activator.CreateInstance(srcBoxType)!;
        srcBoxType.GetProperty(nameof(Box<int>.Value))!.SetValue(srcBox, input);

        var mapMethod = typeof(IMapper)
            .GetMethods()
            .Single(m => m.Name == nameof(IMapper.Map) && m.GetGenericArguments().Length == 2 && m.GetParameters().Length == 1)
            .MakeGenericMethod(srcBoxType, dstBoxType);

        var dstBox = mapMethod.Invoke(mapper, [srcBox])!;
        var actual = dstBoxType.GetProperty(nameof(Box<int>.Value))!.GetValue(dstBox);

        Assert.Equal(expected, actual);
    }

    public static TheoryData<Type, Type> DisallowedNumericPairs() => new()
    {
        { typeof(int), typeof(float) },
        { typeof(uint), typeof(float) },
        { typeof(long), typeof(float) },
        { typeof(long), typeof(double) },
        { typeof(ulong), typeof(double) },
        { typeof(double), typeof(decimal) },
        { typeof(decimal), typeof(double) },
        { typeof(long), typeof(int) },
        { typeof(int), typeof(byte) },
        { typeof(nint), typeof(long) },
        { typeof(nuint), typeof(ulong) },
        { typeof(int), typeof(uint) },
        { typeof(sbyte), typeof(byte) },
        { typeof(double), typeof(float) },
    };

    [Theory]
    [MemberData(nameof(DisallowedNumericPairs))]
    public void Numeric_LossyOrNarrowing_ReportsConfigError(Type sourceType, Type destType)
    {
        var srcBoxType = typeof(Box<>).MakeGenericType(sourceType);
        var dstBoxType = typeof(Box<>).MakeGenericType(destType);

        var config = new MappingConfiguration();
        typeof(MappingConfiguration)
            .GetMethod(nameof(MappingConfiguration.CreateMap))!
            .MakeGenericMethod(srcBoxType, dstBoxType)
            .Invoke(config, null);

        Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
    }

    [Fact]
    public void Nullable_ToNonNullable_NullThrowsMappingException()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<int?>, Box<int>>();
        var mapper = config.BuildMapper();

        var ok = mapper.Map<Box<int?>, Box<int>>(new Box<int?> { Value = 42 });
        Assert.Equal(42, ok.Value);

        Assert.Throws<MappingException>(() =>
            mapper.Map<Box<int?>, Box<int>>(new Box<int?> { Value = null }));
    }

    [Fact]
    public void Nullable_ValueToNullable_Assigns()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<int>, Box<int?>>();
        var mapper = config.BuildMapper();

        var mapped = mapper.Map<Box<int>, Box<int?>>(new Box<int> { Value = 99 });
        Assert.Equal(99, mapped.Value);
    }

    [Fact]
    public void Enum_ByName_MapsCorrectly_AndMissingNameInTarget_ReportsConfigError()
    {
        var validConfig = new MappingConfiguration();
        validConfig.CreateMap<Box<SourceRole>, Box<TargetRoleSuperset>>();
        var mapper = validConfig.BuildMapper();

        var mapped = mapper.Map<Box<SourceRole>, Box<TargetRoleSuperset>>(new Box<SourceRole> { Value = SourceRole.Admin });
        Assert.Equal(TargetRoleSuperset.Admin, mapped.Value);

        var invalidConfig = new MappingConfiguration();
        invalidConfig.CreateMap<Box<SourceRole>, Box<TargetRoleMissing>>();

        var ex = Assert.Throws<MappingConfigurationException>(() => invalidConfig.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("Admin", StringComparison.Ordinal));
    }

    [Fact]
    public void Enum_UndefinedValue_ThrowsMappingException_MessageWithoutValue()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<SourceRole>, Box<TargetRoleSuperset>>();
        var mapper = config.BuildMapper();

        const int undefinedNumeric = 987654;
        var ex = Assert.Throws<MappingException>(() =>
            mapper.Map<Box<SourceRole>, Box<TargetRoleSuperset>>(new Box<SourceRole> { Value = (SourceRole)undefinedNumeric }));

        Assert.DoesNotContain("987654", ex.Message, StringComparison.Ordinal);
        Assert.Null(ex.InnerException);
    }

    [Fact]
    public void Enum_Flags_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<FlagsRole>, Box<TargetFlagsRole>>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("Flags", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public void Enum_ToString_UsesName()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<SourceRole>, Box<string>>();
        var mapper = config.BuildMapper();

        var mapped = mapper.Map<Box<SourceRole>, Box<string>>(new Box<SourceRole> { Value = SourceRole.Admin });
        Assert.Equal("Admin", mapped.Value);
    }

    [Theory]
    [InlineData("User,Admin")]
    [InlineData(" Admin")]
    [InlineData("admin")]
    [InlineData("2")]
    [InlineData("")]
    public void StringToEnum_ExactNameOnly(string invalidInput)
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<string>, Box<SourceRole>>();
        var mapper = config.BuildMapper();

        var valid = mapper.Map<Box<string>, Box<SourceRole>>(new Box<string> { Value = "Admin" });
        Assert.Equal(SourceRole.Admin, valid.Value);

        var ex = Assert.Throws<MappingException>(() =>
            mapper.Map<Box<string>, Box<SourceRole>>(new Box<string> { Value = invalidInput }));

        if (!string.IsNullOrEmpty(invalidInput))
        {
            Assert.DoesNotContain(invalidInput, ex.Message, StringComparison.Ordinal);
        }

        Assert.Null(ex.InnerException);
    }

    [Fact]
    public void Enum_ToNumeric_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<SourceRole>, Box<int>>();
        config.CreateMap<Box<int>, Box<SourceRole>>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Equal(2, ex.Errors.Count);
    }

    [Fact]
    public void Number_ToString_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<Box<int>, Box<string>>();

        Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
    }
}
