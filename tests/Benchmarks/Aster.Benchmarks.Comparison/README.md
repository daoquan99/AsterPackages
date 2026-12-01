# Mediator Comparison Benchmarks (`Aster.Benchmarks.Comparison`)

Fair, parity-verified cross-library micro-benchmarks comparing ASTER Mediator against MediatR, Mediator (`martinothamar`), and MassTransit Mediator (with Foundatio.Mediator in isolated assembly `Aster.Benchmarks.Comparison.Foundatio` and WolverineFx in separate framework table `Aster.Benchmarks.Frameworks`). See `docs/specs/aster/tech-design-p10.md` (§2.1, §2.2, §2.5) and `docs/adr/ADR-024-benchmark-competitors-and-methodology.md`.

## Scenarios (No `[IterationSetup]`)

- **`MediatorResolveOnceBenchmarks`:** Root `ServiceProvider`, a single long-lived `IServiceScope`, and resolved `ISender`/`IPublisher`/request-client are created in `[GlobalSetup]`. Measures dispatch + transient handler/behavior activation without `[IterationSetup]`/`[IterationCleanup]` (`InvocationCount=1` artefact removed).
- **`MediatorScopePerRequestBenchmarks`:** Every invocation executes `await using var s = provider.CreateAsyncScope()`, resolves the sender/mediator, dispatches, and disposes the scope.
- **Workload:** `Send_NoBehavior_<Lib>`, `Send_TwoBehaviors_<Lib>`, `Publish_TwoHandlers_<Lib>` with `AsterGenerated` as `[Benchmark(Baseline = true)]`.
- **Fairness Gate (`[GlobalSetup]` & `--verify-parity`):** Verifies return value `43`, behavior counter `0` vs `2`, two notification handlers invoked, non-disposable fixtures (`!IDisposable` / `!IAsyncDisposable`), and `ServiceLifetime.Transient` registrations (except where inherent to a library's design, documented below).

## Semantic Differences (§2.2, ADR-024 §6)

| Library | `ExecutionContext` (`Task`/`ValueTask`) | Internal scope | Startup validation | Registration mechanism | Behavior model |
|---|---|---|---|---|---|
| **ASTER (Runtime)** | `Task` / `Task<T>` (`async` dispatch isolates `AsyncLocal` changes) | Uses caller's DI scope; mediator, handlers & behaviors `Transient` | Eager validation of duplicate request handlers and unbindable open behaviors | Reflection assembly scan (`UseGeneratedRegistrations = false`) | `IPipelineBehavior<TRequest, TResponse>` wrapping `next()` |
| **ASTER (Generated)** | `Task` / `Task<T>` (`async` dispatch isolates `AsyncLocal` changes) | Uses caller's DI scope; mediator, handlers & behaviors `Transient` | Eager validation of duplicate request handlers and unbindable open behaviors | Compile-time registration module (`AsterGeneratedMediatorModuleAttribute`) | `IPipelineBehavior<TRequest, TResponse>` wrapping `next()` |
| **MediatR 12.5.0** | `Task` / `Task<T>` | Uses caller's DI scope; mediator, handlers & behaviors `Transient` | Lazy resolution; duplicate handlers overwrite in DI | Reflection assembly scan + open-generic DI | `IPipelineBehavior<TRequest, TResponse>` wrapping `next(ct)` |
| **Mediator 3.0.2** (`martinothamar`) | `ValueTask` / `ValueTask<T>` | Uses caller's DI scope; mediator, handlers & behaviors `Transient` | Compile-time Roslyn generator diagnostics | Compile-time Roslyn source generator | `IPipelineBehavior<TMessage, TResponse>` (`ValueTask`) wrapping `next(msg, ct)` |
| **MassTransit Mediator 8.5.12** | `Task` across async consume pipe | Creates internal consume scope & `ConsumeContext`; `AddMediator` registers consumers/filters `Scoped`, `IMediator` `Singleton` (ResolveOnce) & `IScopedMediator` `Scoped` (ScopePerRequest) | Builds consume pipe topology at startup | Explicit `AddConsumer<T>` registration + expression/pipe compilation | `IFilter<ConsumeContext<T>>` via `UseConsumeFilter` |
| **Foundatio.Mediator 1.3.3** *(isolated in `Aster.Benchmarks.Comparison.Foundatio`)* | `ValueTask` / `ValueTask<T>` | Uses caller's DI scope (`HandlerLifetime = Transient`, `MiddlewareLifetime = Transient`, `MediatorLifetime = Transient`; `ScopedPerInvoke` available) | Compile-time generator diagnostics + frozen `HandlerRegistry` | Compile-time Roslyn SG (`*Handler`/`*Consumer` convention) + C# call-site `[InterceptsLocation]` interceptors | Source-generated middleware (`[Middleware(ExplicitOnly = true)]` + `[UseMiddleware]`, `ExecuteAsync` wrapping `HandlerExecutionDelegate`) |
| **WolverineFx 6.67.0** *(separate table in `Aster.Benchmarks.Frameworks`)* | `Task` / `Task<T>` via `IMessageBus.InvokeAsync` | Full `IHost` runtime; creates internal `MessageContext` and resolves/instantiates handlers & middleware per invocation | Validates discovery and compiles handler chains (`IndeterminateRoutesException` on missing/sync-primitive handlers) | Runtime Roslyn codegen (`TypeLoadMode.Dynamic` + `WolverineFx.RuntimeCompilation`) with `DisableConventionalDiscovery().IncludeType<...>()` | Runtime-compiled conventional middleware (`[Middleware(typeof(...))]` `Before()` inline in chain) |

## Verification & Smoke Commands

```powershell
# Verify parity & fairness across Comparison + Foundatio (+ Mapping)
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --verify-parity

# Smoke dry-run (do NOT run DefaultJob outside the W4 measurement window)
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --filter *Mediator* --job dry
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --filter *Foundatio* --job dry
```
