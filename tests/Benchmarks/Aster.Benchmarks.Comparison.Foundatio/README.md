# Foundatio.Mediator Comparison Benchmarks (`Aster.Benchmarks.Comparison.Foundatio`)

Isolated library project comparing ASTER generated registration (`AsterGenerated`) against `Foundatio.Mediator` 1.3.3 (`tech-design-p10.md` §2.1, §2.2; `ADR-024` §3).

## Assembly Isolation

- `Foundatio.Mediator` uses compile-time C# call-site `[InterceptsLocation]` interceptors and convention-based handler discovery (`*Handler` / `*Consumer`).
- Keeping this suite in a dedicated assembly prevents Foundatio's generator from scanning fixtures of other mediator libraries.
- Baseline ASTER fixtures in this assembly are named `*Processor` and marked `[FoundatioIgnore]` so Foundatio never discovers them (`ADR-024` §3, §13 R17).
- Discovered and run from `Aster.Benchmarks.Comparison` via `BenchmarkSwitcher.FromAssemblies`.

## Semantic Differences (§2.2)

| Library | `ExecutionContext` (`Task`/`ValueTask`) | Internal scope | Startup validation | Registration mechanism | Behavior model |
|---|---|---|---|---|---|
| **ASTER (Generated)** | `Task` / `Task<T>` (`async` dispatch isolates `AsyncLocal` changes) | Uses caller's DI scope; mediator, handlers & behaviors `Transient` | Eager validation of duplicate request handlers and unbindable open behaviors | Compile-time registration module (`AsterGeneratedMediatorModuleAttribute`) | `IPipelineBehavior<TRequest, TResponse>` wrapping `next()` |
| **Foundatio.Mediator 1.3.3** | `ValueTask` / `ValueTask<T>` | Uses caller's DI scope (`MediatorConfiguration` sets `HandlerLifetime = Transient`, `MiddlewareLifetime = Transient`; `SetMediatorLifetime(Transient)`) | Compile-time Roslyn diagnostics + frozen `HandlerRegistry` | Compile-time Roslyn SG (`*Handler` convention) + C# `[InterceptsLocation]` interceptors | `[Middleware(ExplicitOnly = true)]` + `[UseMiddleware]` (`ExecuteAsync(object, HandlerExecutionDelegate)` wrapping `next()`); generated wrapper also emits `Foundatio.Mediator` `ActivitySource` tracing by default |

## Verification & Smoke Commands

```powershell
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --verify-parity
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --filter *Foundatio* --job dry
```
