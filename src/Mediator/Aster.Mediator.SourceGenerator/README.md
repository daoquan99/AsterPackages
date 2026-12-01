# Aster.Mediator.SourceGenerator

Roslyn incremental source generator for `Aster.Mediator` that emits a compile-time handler registration module and
removes startup reflection scanning (`Assembly.GetTypes()`) and `MakeGenericType` for request dispatchers and
notification invokers.

## Usage

Reference both `Aster.Mediator` and `Aster.Mediator.SourceGenerator` (analyzer-only, development dependency) in the
project that declares the handlers. Nothing else changes: `RegisterServicesFromAssembly` /
`RegisterServicesFromAssemblyContaining<T>()` picks up the generated module automatically. Requires .NET SDK 9.0.300
or later (Roslyn 4.14).

The generator writes `AsterMediator.g.cs` containing an internal `Aster.Mediator.Generated.AsterMediatorModule_<hash>`
(hash = first 16 hex characters of SHA-256 of the assembly name) and an assembly-level
`[AsterGeneratedMediatorModule]` attribute pointing at it.

## Behavior

- Same handler rules as reflection scanning: concrete, non-abstract, non-open-generic classes implementing
  `IRequestHandler<,>` / `INotificationHandler<>` (including interfaces inherited from base classes).
- The runtime orders the handlers of each assembly by their real `Type.FullName` (ordinal), exactly like the
  reflection scan, so notification dispatch order is identical on both paths.
- If any handler cannot be referenced from generated code (private/protected nesting, `file` types, inaccessible type
  arguments), no module is generated and the whole assembly keeps using reflection (ASTER1002).
- A module with an unknown `ContractVersion` is ignored silently and reflection is used.
- Set `AsterMediatorOptions.UseGeneratedRegistrations = false` to force reflection scanning, for example when some
  handlers are produced by another source generator (the generator cannot see other generators' output).

## Diagnostics

| ID | Severity | Meaning |
|---|---|---|
| ASTER1001 | Error | Two handlers for the same request/response pair in one assembly |
| ASTER1002 | Info | A handler is not accessible from generated code; the assembly uses reflection |
| ASTER1003 | Warning | Open generic handler ignored (same as runtime) |
| ASTER1004 | Warning | The generator is referenced without a compatible `Aster.Mediator` |
