namespace Aster.Mapping.Tests;

public sealed class ConstructorAndConventionTests
{
    private sealed class OrderSource
    {
        public int Id { get; set; }
        public string Customer { get; set; } = string.Empty;
        public decimal Total { get; set; }
    }

    private sealed class MultiCtorDest
    {
        public string ChosenCtor { get; }
        public int Id { get; }
        public string Customer { get; }
        public decimal Total { get; }

        public MultiCtorDest(int id)
        {
            ChosenCtor = "1-param";
            Id = id;
            Customer = string.Empty;
        }

        public MultiCtorDest(int id, string customer)
        {
            ChosenCtor = "2-param";
            Id = id;
            Customer = customer;
        }

        public MultiCtorDest(int id, string customer, decimal total, Guid unmapped)
        {
            ChosenCtor = "4-param";
            Id = id;
            Customer = customer;
            Total = total;
            _ = unmapped;
        }
    }

    private sealed class CaseInsensitiveCtorDest
    {
        public CaseInsensitiveCtorDest(int ID, string cUsToMeR)
        {
            Id = ID;
            Customer = cUsToMeR;
        }

        public int Id { get; }
        public string Customer { get; }
    }

    private sealed class UnsatisfiableCtorDest
    {
        public UnsatisfiableCtorDest(Guid unknownId)
        {
            UnknownId = unknownId;
        }

        public Guid UnknownId { get; }
    }

    private sealed class TrackedSetterDest
    {
        private int _id;

        public TrackedSetterDest(int id)
        {
            _id = id;
            CtorCallCount++;
        }

        public int CtorCallCount { get; }
        public int IdSetterCallCount { get; private set; }

        public int Id
        {
            get => _id;
            set
            {
                _id = value;
                IdSetterCallCount++;
            }
        }

        public string Customer { get; set; } = string.Empty;
    }

    private sealed class CaseSourceExactAndLower
    {
        public string Name { get; set; } = string.Empty;
        public string name { get; set; } = string.Empty;
    }

    private sealed class CaseDestExact
    {
        public string Name { get; set; } = string.Empty;
    }

    private sealed class CaseDestFallback
    {
        public string nAmE { get; set; } = string.Empty;
    }

    private sealed class SingleLowerSource
    {
        public string customername { get; set; } = string.Empty;
    }

    private sealed class SinglePascalDest
    {
        public string CustomerName { get; set; } = string.Empty;
    }

    [Fact]
    public void Ctor_NoParameterless_PicksLongestSatisfiableCtor()
    {
        var config = new MappingConfiguration();
        config.CreateMap<OrderSource, MultiCtorDest>();
        var mapper = config.BuildMapper();

        var result = mapper.Map<OrderSource, MultiCtorDest>(new OrderSource
        {
            Id = 42,
            Customer = "Ada",
            Total = 99.5m,
        });

        Assert.Equal("2-param", result.ChosenCtor);
        Assert.Equal(42, result.Id);
        Assert.Equal("Ada", result.Customer);
    }

    [Fact]
    public void Ctor_ParamsMatchCaseInsensitive()
    {
        var config = new MappingConfiguration();
        config.CreateMap<OrderSource, CaseInsensitiveCtorDest>();
        var mapper = config.BuildMapper();

        var result = mapper.Map<OrderSource, CaseInsensitiveCtorDest>(new OrderSource
        {
            Id = 10,
            Customer = "Grace",
        });

        Assert.Equal(10, result.Id);
        Assert.Equal("Grace", result.Customer);
    }

    [Fact]
    public void Ctor_NoSatisfiableCtor_ReportsConfigError()
    {
        var config = new MappingConfiguration();
        config.CreateMap<OrderSource, UnsatisfiableCtorDest>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e =>
            e.Contains("no suitable public constructor", StringComparison.OrdinalIgnoreCase)
            && e.Contains(nameof(UnsatisfiableCtorDest), StringComparison.Ordinal));
    }

    [Fact]
    public void Ctor_AssignedProperty_NotAssignedTwice()
    {
        var config = new MappingConfiguration();
        config.CreateMap<OrderSource, TrackedSetterDest>();
        var mapper = config.BuildMapper();

        var result = mapper.Map<OrderSource, TrackedSetterDest>(new OrderSource
        {
            Id = 5,
            Customer = "Linus",
        });

        Assert.Equal(1, result.CtorCallCount);
        Assert.Equal(0, result.IdSetterCallCount);
        Assert.Equal(5, result.Id);
        Assert.Equal("Linus", result.Customer);
    }

    [Fact]
    public void Convention_ExactMatchPreferred_CaseInsensitiveFallback()
    {
        var config = new MappingConfiguration();
        config.CreateMap<CaseSourceExactAndLower, CaseDestExact>();
        config.CreateMap<SingleLowerSource, SinglePascalDest>();
        var mapper = config.BuildMapper();

        var exact = mapper.Map<CaseSourceExactAndLower, CaseDestExact>(new CaseSourceExactAndLower
        {
            Name = "Exact",
            name = "Lower",
        });
        Assert.Equal("Exact", exact.Name);

        var fallback = mapper.Map<SingleLowerSource, SinglePascalDest>(new SingleLowerSource
        {
            customername = "Fallback",
        });
        Assert.Equal("Fallback", fallback.CustomerName);
    }

    [Fact]
    public void Convention_TwoSourceMembersDifferOnlyByCase_ReportsAmbiguous()
    {
        var config = new MappingConfiguration();
        config.CreateMap<CaseSourceExactAndLower, CaseDestFallback>();

        var ex = Assert.Throws<MappingConfigurationException>(() => config.BuildMapper());
        Assert.Contains(ex.Errors, e => e.Contains("ambiguous", StringComparison.OrdinalIgnoreCase));
    }
}
