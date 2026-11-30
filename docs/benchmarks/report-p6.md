# Benchmark report — Phase 6–9 (`<yyyy-mm-dd>`)

> **Status: TEMPLATE (numbers pending Coordinator idle-machine `--job default` run).**
> Coordinator ran `--job dry` on 2026-12-01: 26 benchmarks ran and `[GlobalSetup]` parity/fairness assertions passed; dry-run numbers are not used for speed comparisons. Default-job measurements must be filled by the Coordinator on an idle machine using the commands in [Reproduce](#reproduce).

## Environment

| Item | Value |
|---|---|
| BenchmarkDotNet | `<0.15.8>` |
| OS | `<OS / version / architecture>` |
| CPU | `<CPU model, physical/logical cores, max clock>` |
| RAM | `<RAM GiB>` |
| .NET SDK | `<dotnet --version>` (pinned by `global.json`: `11.0.100`) |
| Runtime(s) | `<e.g. .NET 10.0.x, X64 RyuJIT x86-64-v3>` |
| JIT / GC mode | `<TieredPGO / Concurrent Workstation>` |
| Job | `DefaultJob` (`<WarmupCount=..., IterationCount=...>`) |
| Power plan | `<High performance / Balanced>` |
| Machine idle note | `<Coordinator note: confirm no parallel lanes or heavy background load during measurement>` |
| W0 Baseline environment | [baseline-bbf02f4/environment.md](baseline-bbf02f4/environment.md) |

## Versions

| Component | Version |
|---|---|
| ASTER | `<commit SHA>` |
| MediatR | `12.5.0` |
| Mediator (martinothamar) | `3.0.2` (`Mediator.SourceGenerator` + `Mediator.Abstractions`) |
| AutoMapper | `14.0.0` |
| Riok.Mapperly | `4.3.1` |
| BenchmarkDotNet | `0.15.8` |

## Methodology & Fairness

### Mediator scenarios (`MediatorComparisonBenchmarks`)
- All four variants (`AsterRuntime`, `AsterGenerated`, `MediatR`, `Mediator` 3.0.2) use `Microsoft.Extensions.DependencyInjection.ServiceCollection`.
- Handlers, pipeline behaviors, and mediator instances are configured with `ServiceLifetime.Transient` (`MediatorOptions.ServiceLifetime = ServiceLifetime.Transient` via assembly attribute for `Mediator` 3.0.2; `MediatRServiceConfiguration.Lifetime = ServiceLifetime.Transient`; `AsterMediatorOptions.HandlerLifetime = ServiceLifetime.Transient` and `MediatorLifetime = ServiceLifetime.Transient`).
- One `IServiceScope` per container is created in `[IterationSetup]` and disposed in `[IterationCleanup]` (outside measured invocations), matching the `ISender`/`IPublisher` resolution lifecycle across all libraries.
- All behaviors are no-op pass-throughs that increment an injected singleton `BenchInvocationCounter`.
- `[GlobalSetup]` verifies:
  1. `AsterGenerated` uses the compile-time module (`GeneratedModuleUseCount == 1`, `ReflectionScanCount == 0`) while `AsterRuntime` uses reflection (`ReflectionScanCount == 1`, `GeneratedModuleUseCount == 0`).
  2. All handler, behavior, sender, and publisher DI descriptors have `ServiceLifetime.Transient`.
  3. All implementations return identical results (`43`), invoke the expected number of behaviors (`0` vs `2`) and notification handlers (`2`), and create distinct transient instances across calls.

### Mapping scenarios (`MappingFlatComparisonBenchmarks`, `MappingNestedComparisonBenchmarks`)
- All mapper configurations and expression compilations (`MappingConfiguration.BuildMapper()`, `AutoMapper.MapperConfiguration.CompileMappings()`, `[GenerateMappings]`, `[Mapper]`) are executed in `[GlobalSetup]`, outside measured methods.
- **Flat DTO (`MappingFlatComparisonBenchmarks`):** 10 properties including lossless `int -> long` numeric widening.
- **Nested 3-level DTO + List (`MappingNestedComparisonBenchmarks`):** 3 object levels (`Order -> Customer -> Address`), enum-by-name (`OrderStatus -> OrderStatusDto`, using fixture `Status = OrderStatus.Shipped` whose underlying values differ between source `2` and destination `0`; `Confirmed` shares `1` in both enums), and a 10-element `List<OrderLine>` collection. Within `Aster.Benchmarks.Comparison`, inline nested mapping on/off is compared by the `AsterRuntime` (`InlineNestedMaps = false`) and `AsterInline` (`InlineNestedMaps = true`) pair; the benchmark also includes `AsterGenerated` (`IMapper`), `AsterGeneratedDirect` (static partial call), `AutoMapper`, `Mapperly`, and `HandWritten` (baseline).
- `[GlobalSetup]` asserts JSON deep equality of every implementation against `HandWritten` and verifies that the nested fixture's source and destination enum underlying values differ.

### Semantic Differences

| Area | ASTER | MediatR 12.5.0 | Mediator 3.0.2 (martinothamar) |
|---|---|---|---|
| Startup validation | Eager validation; fails on duplicate `(TRequest, TResponse)` handlers and unbindable open behaviors | Allows registration order overwrite / runtime resolution | Compile-time generator diagnostics |
| ExecutionContext isolation | `Send`/`Publish` stay `async` (`Task`) so `AsyncLocal`/`Activity.Current` changes do not leak to caller | `Task`-based async dispatch | Returns `ValueTask` / `ValueTask<T>` and also exposes concrete monomorphized methods |
| Registration mechanism | Reflection scan (`UseGeneratedRegistrations = false`) or generated module (`UseGeneratedRegistrations = true`) | Reflection assembly scan + open generic DI | Compile-time Roslyn source generator |

| Area | ASTER Mapping | AutoMapper 14.0.0 | Riok.Mapperly 4.3.1 |
|---|---|---|---|
| Startup / compile validation | Eager validation of unmapped destination members, lossless numeric rules, enum completeness; SG checks at compile time | Runtime `AssertConfigurationIsValid()` (`MemberList.Destination`); flattens by convention | Compile-time Roslyn generator (`RMG*` diagnostics) |
| Cycle & depth protection | Runtime `MaxDepth` (default 64) + stack-space check (`MappingException`); generated maps verify v2 structural fingerprint | Optional `MaxDepth` (enables reference tracking); no compile-time fingerprint | No built-in runtime `MaxDepth` enforcement or `IMapper` abstraction |
| Name matching | Exact first, then ASCII-only case fold (`A-Z`/`a-z`) | Reflection/convention flattening, case-insensitive | Compile-time property matching |

## Results (`Aster.Benchmarks.Comparison`)

> Reporting rule (§R1.12): report raw BenchmarkDotNet `Mean`, `Error`, `StdDev`, `Ratio`, `Allocated` values without re-rounding. Only describe a difference as **"faster"** when `Mean ± Error` intervals do not overlap; otherwise report **"no meaningful difference"**.

### Mediator (`MediatorComparisonBenchmarks`)

| Method | Mean | Error | StdDev | Gen0 | Allocated |
|---|---:|---:|---:|---:|---:|
| `Send_NoBehavior_AsterRuntime` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_NoBehavior_AsterGenerated` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_NoBehavior_MediatR` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_NoBehavior_Mediator` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_TwoBehaviors_AsterRuntime` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_TwoBehaviors_AsterGenerated` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_TwoBehaviors_MediatR` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_TwoBehaviors_Mediator` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Publish_TwoHandlers_AsterRuntime` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Publish_TwoHandlers_AsterGenerated` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Publish_TwoHandlers_MediatR` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Publish_TwoHandlers_Mediator` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |

### Mapping — Flat DTO, 10 properties (`MappingFlatComparisonBenchmarks`)

| Method | Mean | Error | StdDev | Ratio | Allocated |
|---|---:|---:|---:|---:|---:|
| `AsterRuntime` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `AsterGenerated` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `AsterGeneratedDirect` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `AutoMapper` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Mapperly` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `HandWritten` | `TBD` | `TBD` | `TBD` | `1.00` | `TBD` |

### Mapping — Nested 3-level DTO + 10-item List (`MappingNestedComparisonBenchmarks`)

| Method | Mean | Error | StdDev | Ratio | Allocated |
|---|---:|---:|---:|---:|---:|
| `AsterRuntime` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `AsterInline` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `AsterGenerated` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `AsterGeneratedDirect` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `AutoMapper` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Mapperly` | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `HandWritten` | `TBD` | `TBD` | `TBD` | `1.00` | `TBD` |

## Before/after (`Aster.Benchmarks` vs W0 Baseline [`baseline-bbf02f4`](baseline-bbf02f4/README.md))

Baseline captured at `bbf02f4c93164e1d42ea61ff8c84470cb9bd1af0` before Phase 6–9 optimisations (`DefaultJob`, Release, net10.0, i7-13700H).

### Mediator Hot Path (`MediatorBenchmarks`)

| Method | Baseline Mean | Baseline Error | Baseline Allocated | After Mean | After Error | After StdDev | After Allocated | Interpretation |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `Send_NoBehavior` (Transient) | 41.08 ns | 0.742 ns | 248 B | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_TwoBehaviors` (Transient) | 85.06 ns | 1.734 ns | 568 B | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Publish_TwoHandlers` | 37.63 ns | 0.627 ns | 48 B | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `Send_NoBehavior_Singleton` | — | — | — | `TBD` | `TBD` | `TBD` | `TBD` | AC-P1 baseline shape |
| `Send_TwoBehaviors_Singleton` | — | — | — | `TBD` | `TBD` | `TBD` | `TBD` | AC-P1 (`N=2 - N=0 <= 184 B` + 10% = `202 B`) |

### Mapping (`MappingBenchmarks` & `MappingInlineBenchmarks` in `Aster.Benchmarks`)

`MappingBenchmarks` and `MappingInlineBenchmarks` belong to `tests/Benchmarks/Aster.Benchmarks` (not `Aster.Benchmarks.Comparison`); `MappingInlineBenchmarks` toggles `InlineNestedMaps = true` vs `false` on the `MappingBenchmarks` nested DTO + 10-item list scenario.

| Benchmark / Method | Baseline Mean | Baseline Error | Baseline Allocated | After Mean | After Error | After StdDev | After Allocated | Interpretation |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `MappingBenchmarks`: `Flat DTO (10 properties)` | 19.63 ns | 0.452 ns | 104 B | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `MappingBenchmarks`: `Nested DTO + List (10 items)` | 157.19 ns | 3.046 ns | 792 B | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `MappingInlineBenchmarks`: `InlineNestedMaps=True` | — | — | — | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |
| `MappingInlineBenchmarks`: `InlineNestedMaps=False` | — | — | — | `TBD` | `TBD` | `TBD` | `TBD` | `TBD` |

## Interpretation

- `<To be completed by Coordinator after running DefaultJob on an idle machine. Only state claims directly supported by non-overlapping Mean ± Error intervals and Measured Allocated bytes.>`
- **Known scope limits (tech-design-p6-p9 §R1.12, §6.7):**
  - Single-machine micro-benchmarks without disk, network, or broker I/O; results depend on CPU, runtime, and DI container overhead.
  - Broker and database throughput benchmarks (RabbitMQ publisher/consumer, Kafka, SQL outbox claim/cleanup backlog recovery from blueprint §12) are deferred in v1 and not claimed here.

## Reproduce

Run from repository root on an idle machine with `global.json` SDK pinned (`11.0.100`):

```powershell
# 1. Comparison suite (default job for final report)
pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks.Comparison -Job default -Filter '*' -Label comparison

# 2. ASTER before/after suite (default job for final report)
pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks -Job default -Filter '*' -Label after

# 3. CI / local smoke verification (dry job + parity/fairness assertions)
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --filter * --job dry
```
