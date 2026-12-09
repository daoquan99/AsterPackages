# Aster.Mapping.SourceGenerator

Roslyn incremental source generator for `Aster.Mapping` that emits compile-time `static partial` mapping methods for `[GenerateMappings]` classes with structural fingerprint `v2` verification (`netstandard2.0` analyzer-only package, requires .NET SDK `9.0.300+` / Roslyn `4.14`).

## Installation

```bash
dotnet add package Aster.Mapping
dotnet add package Aster.Mapping.SourceGenerator
```

Mark the analyzer as a development dependency (`PrivateAssets="all"`) in your project file when packing libraries:

```xml
<ItemGroup>
  <PackageReference Include="Aster.Mapping" Version="1.0.0" />
  <PackageReference Include="Aster.Mapping.SourceGenerator" Version="1.0.0" PrivateAssets="all" />
</ItemGroup>
```

## Quick Start

```csharp
using Aster.Mapping;

[GenerateMappings(MaxDepth = 64)]
public static partial class OrderMappings
{
    [MapMember(nameof(Order.CustomerName), nameof(OrderDto.Name))]
    [IgnoreMember(nameof(OrderDto.InternalNote))]
    public static partial OrderDto ToDto(Order source);
}

// Register generated maps with Aster.Mapping DI:
services.AddAsterMapping(cfg =>
{
    OrderMappings.RegisterAsterMappings(cfg);
});
```

## Documentation

- [Source Generators Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/source-generators.md)
- [Mapping Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/mapping.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
