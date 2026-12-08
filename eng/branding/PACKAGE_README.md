# ASTER

ASTER is a modular .NET ecosystem of independent NuGet packages for **in-process mediation** (`Aster.Mediator`), **object mapping** (`Aster.Mapping`), and **distributed messaging** (`Aster.Messaging`, transports for RabbitMQ / Kafka / Redis / InMemory, and persistence for EF Core / Dapper / MongoDB). It is free to use under the Apache-2.0 license.

## Installation

Install only the packages your application needs:

```bash
# In-process Mediator & Mapping (plus optional Roslyn source generators)
dotnet add package Aster.Mediator --prerelease
dotnet add package Aster.Mapping --prerelease

# Distributed Messaging runtime + transport / persistence adapters
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Transport.RabbitMQ --prerelease
dotnet add package Aster.Messaging.Persistence.EFCore --prerelease
```

Runtime libraries multi-target `net8.0`, `net10.0` (recommended LTS), and `net11.0`. Source generator packages target `netstandard2.0` (`PrivateAssets="all"`) and require .NET SDK `9.0.300+` (Roslyn `4.14`). Messaging delivery is **at-least-once** across every transport (not **exactly-once**).

## Links

- [Repository & Package Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md)
- [Documentation & Getting Started](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/getting-started.md)
- [Benchmarks & Soak Reports](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md)
- [Changelog](https://github.com/daoquan99/AsterPackages/blob/main/CHANGELOG.md)
- [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)
