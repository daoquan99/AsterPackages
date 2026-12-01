namespace Aster.Benchmarks.MappingModels;

public static class MappingBenchmarkFixtures
{
    public static FlatSourceDto CreateFlatSource() => new()
    {
        Id = 1001,
        Code = "ORD-1001",
        FirstName = "Ada",
        LastName = "Lovelace",
        Email = "ada@example.com",
        Age = 36,
        Score = 98.5,
        Total = 1234.56m,
        IsActive = true,
        CreatedAtUtc = new DateTimeOffset(2026, 11, 29, 0, 0, 0, TimeSpan.Zero),
    };

    public static FlatDestDto CreateExistingFlatDestSeed() => new()
    {
        Id = -999,
        Code = "STALE-CODE",
        FirstName = "Stale",
        LastName = "Target",
        Email = "stale@example.invalid",
        Age = -1,
        Score = -1.25,
        Total = -99.99m,
        IsActive = false,
        CreatedAtUtc = new DateTimeOffset(2020, 1, 1, 0, 0, 0, TimeSpan.Zero),
    };

    public static NestedOrderSourceDto CreateNestedSource()
    {
        var lines = new List<NestedOrderLineSourceDto>(10);
        for (var i = 0; i < 10; i++)
        {
            lines.Add(new NestedOrderLineSourceDto
            {
                LineNumber = i + 1,
                Sku = $"SKU-{i + 1:000}",
                Quantity = i + 2,
                UnitPrice = 12.50m + i,
            });
        }

        return new NestedOrderSourceDto
        {
            OrderId = 5001,
            CustomerName = "Grace Hopper",
            Status = OrderStatus.Shipped,
            Customer = new NestedCustomerSourceDto
            {
                CustomerId = 9001,
                Email = "grace@example.com",
                PrimaryAddress = new NestedAddressSourceDto
                {
                    Street = "100 Main St",
                    City = "New York",
                    PostalCode = "10001",
                    Country = "US",
                },
            },
            Lines = lines,
        };
    }

    public static Collection1000SourceDto CreateCollection1000Source()
    {
        var items = new List<CollectionItemSourceDto>(1000);
        for (var i = 0; i < 1000; i++)
        {
            items.Add(new CollectionItemSourceDto
            {
                Id = 10_000 + i,
                Code = $"ITM-{i + 1:0000}",
                Name = $"Catalog Item {i + 1}",
                Price = 5.25m + (i % 50),
                IsAvailable = (i & 1) == 0,
            });
        }

        return new Collection1000SourceDto { Items = items };
    }

    public static Wide50SourceDto CreateWide50Source()
    {
        var baseUtc = new DateTime(2026, 12, 1, 8, 30, 0, DateTimeKind.Utc);
        return new Wide50SourceDto
        {
            Int01 = 101,
            Int02 = 102,
            Int03 = 103,
            Int04 = 104,
            Int05 = 105,
            Int06 = 106,
            Int07 = 107,
            Long01 = 10_000_000_001L,
            Long02 = 10_000_000_002L,
            Long03 = 10_000_000_003L,
            Long04 = 10_000_000_004L,
            Long05 = 10_000_000_005L,
            Long06 = 10_000_000_006L,
            Long07 = 10_000_000_007L,
            Text01 = "Alpha",
            Text02 = "Bravo",
            Text03 = "Charlie",
            Text04 = "Delta",
            Text05 = "Echo",
            Text06 = "Foxtrot",
            Text07 = "Golf",
            Amount01 = 11.11m,
            Amount02 = 22.22m,
            Amount03 = 33.33m,
            Amount04 = 44.44m,
            Amount05 = 55.55m,
            Amount06 = 66.66m,
            Timestamp01 = baseUtc.AddMinutes(1),
            Timestamp02 = baseUtc.AddMinutes(2),
            Timestamp03 = baseUtc.AddMinutes(3),
            Timestamp04 = baseUtc.AddMinutes(4),
            Timestamp05 = baseUtc.AddMinutes(5),
            Timestamp06 = baseUtc.AddMinutes(6),
            Key01 = new Guid("00000000-0000-0000-0000-000000000001"),
            Key02 = new Guid("00000000-0000-0000-0000-000000000002"),
            Key03 = new Guid("00000000-0000-0000-0000-000000000003"),
            Key04 = new Guid("00000000-0000-0000-0000-000000000004"),
            Key05 = new Guid("00000000-0000-0000-0000-000000000005"),
            Key06 = new Guid("00000000-0000-0000-0000-000000000006"),
            Flag01 = true,
            Flag02 = false,
            Flag03 = true,
            Flag04 = false,
            Flag05 = true,
            Flag06 = false,
            Ratio01 = 0.125,
            Ratio02 = 0.250,
            Ratio03 = 0.375,
            Ratio04 = 0.500,
            Ratio05 = 0.625,
        };
    }

    public static RecordCtorSourceDto CreateRecordCtorSource() => new()
    {
        Id = 7001,
        Code = "REC-7001",
        Title = "Positional Record Target",
        Amount = 499.95m,
        IsEnabled = true,
        CreatedAtUtc = new DateTimeOffset(2026, 12, 1, 12, 0, 0, TimeSpan.Zero),
    };

    public static NullableEnumSourceDto CreateNullableEnumSource() => new()
    {
        NonNullInt = 42,
        NullInt = null,
        NonNullLong = 9_000_000_001L,
        NullLong = null,
        StatusText = OrderStatus.Shipped,
        ParsedStatus = "Confirmed",
        MappedStatus = OrderStatus.Shipped,
        NullableMappedStatus = OrderStatus.Pending,
        NullMappedStatus = null,
    };
}
