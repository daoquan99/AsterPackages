# Framework Reference Benchmarks (`Aster.Benchmarks.Frameworks`)

Separate **framework reference** benchmark comparing ASTER generated registration (`AsterGenerated`) against `WolverineFx` 6.67.0 (`+ WolverineFx.RuntimeCompilation` 6.67.0). See `docs/specs/aster/tech-design-p10.md` (§2.1, §2.2, §R1 R10-18a) and `docs/adr/ADR-024-benchmark-competitors-and-methodology.md` (§2, §6).

> **Separate table rule (`ADR-024` §2):** Wolverine is a full messaging and application framework (`IHost`, runtime Roslyn codegen, transports, durability). It is reported in a separate "framework reference" table and is **not** ranked directly alongside standalone mediator libraries.

## Configuration & Fairness

- Host built with `Host.CreateEmptyApplicationBuilder` (`DisableDefaults = true`) and started once in `[GlobalSetup]`.
- `opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic` (default, backed by `WolverineFx.RuntimeCompilation`).
- `opts.Discovery.DisableConventionalDiscovery()` with explicit `.IncludeType<...>()` for Wolverine fixture handlers only; ASTER `*Processor` types are also marked `[WolverineIgnore]`.
- Requests and notifications invoke `IMessageBus.InvokeAsync<T>` / `IMessageBus.InvokeAsync` inline (under Wolverine 6.x default `MultipleHandlerBehavior.ClassicCombineIntoOneLogicalHandler`, both notification handlers run inline during `InvokeAsync`).

## Semantic Differences (§2.2)

| Library | `ExecutionContext` (`Task`/`ValueTask`) | Internal scope | Startup validation | Registration mechanism | Behavior model |
|---|---|---|---|---|---|
| **ASTER (Generated)** | `Task` / `Task<T>` (`async` dispatch isolates `AsyncLocal` changes) | Uses caller's DI scope; mediator, handlers & behaviors `Transient` | Eager validation of duplicate request handlers and unbindable open behaviors | Compile-time registration module (`AsterGeneratedMediatorModuleAttribute`) | `IPipelineBehavior<TRequest, TResponse>` wrapping `next()` |
| **WolverineFx 6.67.0** | `Task` / `Task<T>` via `IMessageBus.InvokeAsync` | Full `IHost` runtime; creates internal `MessageContext` and resolves/instantiates handler & middleware per invocation | Validates handler discovery and compiles handler chains (`IndeterminateRoutesException` for missing or sync-primitive handlers) | Runtime Roslyn codegen (`TypeLoadMode.Dynamic` + `WolverineFx.RuntimeCompilation`) with `DisableConventionalDiscovery().IncludeType<...>()` | Runtime-compiled conventional middleware (`[Middleware(typeof(...))]` `Before()` inlined into generated chain) |

## Verification & Smoke Commands

```powershell
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Frameworks -- --verify-parity
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Frameworks -- --filter *FrameworkReference* --job dry
```
