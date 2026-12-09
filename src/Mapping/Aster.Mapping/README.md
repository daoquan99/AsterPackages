# Aster.Mapping

Convention-based and explicitly configurable object mapper for .NET with eager startup validation (`BuildMapper()`), compiled thread-safe delegates (`IMapper`), lossless numeric conversions, deterministic enum mapping, inline nested maps, and `MaxDepth` cycle protection.

## Installation

```bash
dotnet add package Aster.Mapping
```

## Quick Start

```csharp
using Aster.Mapping;
using Microsoft.Extensions.DependencyInjection;

public sealed class Order { public int Id { get; set; } public Customer Customer { get; set; } = new(); }
public sealed class Customer { public string Name { get; set; } = ""; }
public sealed class OrderDto { public long Id { get; set; } public string CustomerName { get; set; } = ""; }

var services = new ServiceCollection();
services.AddAsterMapping(cfg =>
{
    cfg.MaxDepth = 64;
    cfg.CreateMap<Order, OrderDto>()
        .ForMember(d => d.CustomerName, opt => opt.MapFrom(s => s.Customer.Name));
});

using var provider = services.BuildServiceProvider();
var mapper = provider.GetRequiredService<IMapper>();
var dto = mapper.Map<Order, OrderDto>(new Order { Id = 1, Customer = new Customer { Name = "Ada" } });
```

## Documentation

- [Mapping Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/mapping.md)
- [Source Generators Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/source-generators.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
