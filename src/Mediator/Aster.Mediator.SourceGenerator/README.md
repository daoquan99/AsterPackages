# Aster.Mediator.SourceGenerator

Roslyn incremental source generator for `Aster.Mediator` that emits a compile-time handler registration module and removes startup reflection scanning (`Assembly.GetTypes()`) and `MakeGenericType` for request dispatchers and notification invokers (`netstandard2.0` analyzer-only package, requires .NET SDK `9.0.300+` / Roslyn `4.14`).

## Installation

```bash
dotnet add package Aster.Mediator
dotnet add package Aster.Mediator.SourceGenerator
```

Mark the analyzer as a development dependency (`PrivateAssets="all"`) in your project file when packing libraries:

```xml
<ItemGroup>
  <PackageReference Include="Aster.Mediator" Version="1.0.0" />
  <PackageReference Include="Aster.Mediator.SourceGenerator" Version="1.0.0" PrivateAssets="all" />
</ItemGroup>
```

## Usage

Reference both `Aster.Mediator` and `Aster.Mediator.SourceGenerator` in the project that declares the handlers. Existing `AddAsterMediator` registration code automatically picks up `[AsterGeneratedMediatorModule]` unless `UseGeneratedRegistrations = false` is set:

```csharp
using Aster.Mediator;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<CreateOrderHandler>();
    options.UseGeneratedRegistrations = true; // default
});
```

The generator writes `AsterMediator.g.cs` containing an internal `Aster.Mediator.Generated.AsterMediatorModule_<hash>` (hash = first 16 hex characters of SHA-256 of the assembly name) and an assembly-level `[AsterGeneratedMediatorModule]` attribute pointing at it.

## Behavior

- Same handler rules as reflection scanning: concrete, non-abstract, non-open-generic classes implementing `IRequestHandler<,>` / `INotificationHandler<>` (including interfaces inherited from base classes).
- The runtime orders the handlers of each assembly by their real `Type.FullName` (ordinal), exactly like the reflection scan, so notification dispatch order is identical on both paths.
- If any handler cannot be referenced from generated code (private/protected nesting, `file` types, inaccessible type arguments), no module is generated and the whole assembly keeps using reflection (`ASTER1002`).
- A module with an unknown `ContractVersion` is ignored silently and reflection is used.
- Set `AsterMediatorOptions.UseGeneratedRegistrations = false` to force reflection scanning, for example when some handlers are produced by another source generator (the generator cannot see other generators' output).

## Diagnostics

| ID | Severity | Meaning |
|---|---|---|
| `ASTER1001` | Error | Two handlers for the same request/response pair in one assembly |
| `ASTER1002` | Info | A handler is not accessible from generated code; the assembly uses reflection |
| `ASTER1003` | Warning | Open generic handler ignored (same as runtime) |
| `ASTER1004` | Warning | The generator is referenced without a compatible `Aster.Mediator` |

## Documentation

- [Source Generators Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/source-generators.md)
- [Mediator Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/mediator.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
