# Source Generators

ASTER provides two Roslyn incremental source generators targeting `netstandard2.0` (`Microsoft.CodeAnalysis.CSharp` `4.14.0`). Both packages pack strictly into `analyzers/dotnet/cs` as development dependencies (`IncludeBuildOutput=false`) with no runtime `lib/` assembly.

> **Minimum toolchain requirement:** Roslyn 4.14 (`.NET SDK 9.0.300+` or Visual Studio 17.14+).

## `Aster.Mediator.SourceGenerator`

Reference `Aster.Mediator.SourceGenerator` alongside `Aster.Mediator` in assemblies that declare handlers. No registration code changes are required: `RegisterServicesFromAssembly` / `RegisterServicesFromAssemblyContaining<T>()` automatically detects the generated `[assembly: AsterGeneratedMediatorModuleAttribute(...)]` (when `AsterMediatorOptions.UseGeneratedRegistrations` is `true`, the default).

### How It Works

- Emits `AsterMediator.g.cs` containing `internal sealed class AsterMediatorModule_<16hex>` where `<16hex>` is the first 16 hex characters of the SHA-256 hash of the UTF-8 assembly name.
- Registers every concrete, non-abstract, non-open-generic `IRequestHandler<,>` and `INotificationHandler<>` via `AsterGeneratedMediatorRegistrar` along with reflection-free dispatcher/invoker factories (eliminating startup `Assembly.GetTypes()` and `MakeGenericType` for dispatchers).
- `AsterGeneratedMediatorRegistrar` sorts each assembly's handlers by `typeof(THandler).FullName` (ordinal) at registration time so notification dispatch order matches reflection scanning byte-for-byte.
- Set `options.UseGeneratedRegistrations = false` when handlers in the assembly are themselves emitted by another source generator (Roslyn generators cannot observe output from sibling generators).

### Diagnostics (`ASTER1xxx`)

| ID | Severity | Meaning |
|---|---|---|
| `ASTER1001` | Error | More than one handler for the same `(TRequest, TResponse)` pair in one assembly. |
| `ASTER1002` | Info | A handler is inaccessible from generated code (private/protected nested, `file`-local, or inaccessible type argument); the assembly falls back to reflection scanning. |
| `ASTER1003` | Warning | An open generic handler is ignored (matches runtime scanning). |
| `ASTER1004` | Warning | `Aster.Mediator.SourceGenerator` is referenced without a compatible `Aster.Mediator` reference. |

## `Aster.Mapping.SourceGenerator`

Decorate a `static partial` class with `[GenerateMappings]` and declare `static partial` mapping methods:

```csharp
using Aster.Mapping;

[GenerateMappings(MaxDepth = 64)]
public static partial class OrderMappings
{
    [MapMember(nameof(Order.CustomerName), nameof(OrderDto.Name))]
    [IgnoreMember(nameof(OrderDto.InternalNote))]
    public static partial OrderDto ToDto(Order source);

    // Optional: map into an existing destination instance
    public static partial void ToDto(Order source, OrderDto destination);
}
```

Register generated maps into `Aster.Mapping` using the emitted `RegisterAsterMappings` method:

```csharp
services.AddAsterMapping(cfg =>
{
    OrderMappings.RegisterAsterMappings(cfg);
});
```

### Rules, Fingerprint `v2`, and Limitations

- **Parity with runtime:** Enforces exact-first then ASCII-only case-insensitive member matching, first-declared enum aliases (metadata order), lossless numeric conversions, `MaxDepth` checks (`CheckDepth`), and identical `MappingException` error messages.
- **Nested complex members:** Require another partial mapping method for that `(TSourceMember, TDestinationMember)` pair in the **same** `[GenerateMappings]` class.
- **Unsupported in generator v1:** Custom converters (`ITypeConverter<,>` / `AddConverter`), `ReverseMap()`, and expression-based `MapFrom(s => s.Nested.Prop)` are configured on `MappingConfiguration` at runtime instead.
- **Structural fingerprint `v2`:** `RegisterAsterMappings` passes a compile-time structural fingerprint (`v2|<source>|<dest>|{enums}`) computed across public properties, all public constructors, and reachable enum member names/values. `BuildMapper()` verifies it via `GeneratedMappingSupport.ComputeFingerprint` and throws `MappingConfigurationException` ("stale; rebuild") if types or enums changed without regenerating.
- **`MaxDepth` distinction:** Calling `IMapper.Map(...)` uses `MappingConfiguration.MaxDepth`; calling the `static partial` method directly uses `GenerateMappingsAttribute.MaxDepth` (both default to `64`).
- **Known `required` member limitation:** If a destination type declares a `required` member that is satisfied solely through a constructor lacking `[SetsRequiredMembers]`, `Aster.Mapping.SourceGenerator` v1 emits an object creation expression without setting the property initializer and does not emit an `ASTER2xxx` diagnostic; the C# compiler reports `CS9035`.

### Diagnostics (`ASTER2xxx`)

| ID | Severity | Meaning |
|---|---|---|
| `ASTER2001` | Error | Destination member is not mapped. |
| `ASTER2002` | Error | No conversion rule exists between source and destination member types. |
| `ASTER2003` | Error | Complex member needs a partial mapping method in the same class. |
| `ASTER2004` | Error | Member named in `[MapMember]` or `[IgnoreMember]` does not exist or is unusable. |
| `ASTER2005` | Error | Ambiguous ASCII case-insensitive match. |
| `ASTER2006` | Error | Cannot satisfy destination constructor or attempted to ignore a `required` member/parameter. |
| `ASTER2007` | Error | Unsupported enum mapping (missing enum member name or `[Flags]` enum). |
| `ASTER2008` | Error | Invalid `[GenerateMappings]` class (must be `static partial`) or partial method signature. |
| `ASTER2009` | Error | Duplicate partial mapping method for the same `(TSource, TDestination)` kind. |
| `ASTER2010` | Warning | `GenerateMappings.MaxDepth` outside `1..1024` (clamped to `64`). |
