# Benchmark report — Phase 6–9 (`2026-12-01`)

> **Outdated / Superseded notice:** The **Mediator comparison** numbers in this report (`MediatorComparisonBenchmarks`) are **outdated (superseded in Phase 10)** due to the `[IterationSetup]`/`[IterationCleanup]` (`InvocationCount=1`) measurement artefact (ADR-024) and are re-measured in `docs/benchmarks/report-p10.md`. Original measurements below are preserved unchanged for historical reference.

> **Status: FINAL (DefaultJob, 2026-12-01).** Coordinator ran both suites sequentially on an idle workstation (no parallel lanes/builds; CPU load ~2% before start). Raw BenchmarkDotNet artifacts: `artifacts/bench/comparison-21a2616` and `artifacts/bench/after-21a2616` (not committed).

## Environment

| Item | Value |
|---|---|
| BenchmarkDotNet | `0.15.8` |
| OS | Windows 11 (10.0.26300.10075), X64 |
| CPU | 13th Gen Intel Core i7-13700H 2.40GHz, 1 CPU, 14 physical / 20 logical cores |
| RAM | 31.7 GiB |
| .NET SDK | `11.0.100` (pinned by `global.json`: `11.0.100`) |
| Runtime(s) | .NET 10.0.12 (10.0.1226.42308), X64 RyuJIT x86-64-v3 |
| JIT / GC mode | BenchmarkDotNet defaults (TieredPGO on, Concurrent Workstation GC) |
| Job | `DefaultJob` (BDN auto warmup/iteration counts). `MediatorComparisonBenchmarks` runs with `InvocationCount=1, UnrollFactor=1` (forced by `[IterationSetup]`) |
| Power plan | Balanced (same as W0 baseline) |
| Machine idle note | Developer workstation; no other lanes, builds or tests running; `dotnet build-server shutdown` before the run; background OS load not otherwise controlled |
| W0 Baseline environment | [baseline-bbf02f4/environment.md](baseline-bbf02f4/environment.md) |

## Versions

| Component | Version |
|---|---|
| ASTER | `21a2616` (integration/aster-p6, version `1.0.0-rc.1`) |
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

> **Timing caveat.** `[IterationSetup]`/`[IterationCleanup]` (one scope per iteration) force `InvocationCount=1, UnrollFactor=1`, so each measurement is a single call and includes timer/iteration overhead in the microsecond range. `Mean` values here are **not** comparable to the nanosecond numbers in [Before/after](#beforeafter-asterbenchmarks-vs-w0-baseline-baseline-bbf02f4) and most intervals overlap. Only `Allocated` (deterministic) is used for conclusions. Redesigning the scope lifecycle (scope created in `[GlobalSetup]`, many invocations per iteration) is tracked for rc.2.

| Method | Mean | Error | StdDev | Median | Allocated |
|---|---:|---:|---:|---:|---:|
| `Send_NoBehavior_AsterRuntime` | 7.550 μs | 0.8950 μs | 2.6389 μs | 6.000 μs | 168 B |
| `Send_NoBehavior_AsterGenerated` | 7.040 μs | 1.0415 μs | 3.0710 μs | 5.150 μs | 168 B |
| `Send_NoBehavior_MediatR` | 4.712 μs | 0.1383 μs | 0.3878 μs | 4.700 μs | 264 B |
| `Send_NoBehavior_Mediator` | 3.498 μs | 0.2726 μs | 0.7688 μs | 3.600 μs | 88 B |
| `Send_TwoBehaviors_AsterRuntime` | 5.276 μs | 0.1774 μs | 0.4974 μs | 5.300 μs | 400 B |
| `Send_TwoBehaviors_AsterGenerated` | 5.264 μs | 0.1136 μs | 0.3167 μs | 5.200 μs | 400 B |
| `Send_TwoBehaviors_MediatR` | 6.887 μs | 0.1464 μs | 0.4105 μs | 6.800 μs | 648 B |
| `Send_TwoBehaviors_Mediator` | 3.974 μs | 0.1916 μs | 0.5467 μs | 4.100 μs | 368 B |
| `Publish_TwoHandlers_AsterRuntime` | 3.607 μs | 0.2244 μs | 0.6510 μs | 3.700 μs | 48 B |
| `Publish_TwoHandlers_AsterGenerated` | 3.782 μs | 0.2668 μs | 0.7303 μs | 4.050 μs | 48 B |
| `Publish_TwoHandlers_MediatR` | 5.659 μs | 0.1505 μs | 0.4294 μs | 5.600 μs | 440 B |
| `Publish_TwoHandlers_Mediator` | 4.442 μs | 0.0856 μs | 0.0669 μs | 4.450 μs | 112 B |

### Mapping — Flat DTO, 10 properties (`MappingFlatComparisonBenchmarks`)

| Method | Mean | Error | StdDev | Ratio | Allocated |
|---|---:|---:|---:|---:|---:|
| `AsterRuntime` | 18.227 ns | 0.2340 ns | 0.2189 ns | 1.81 | 104 B |
| `AsterGenerated` | 15.425 ns | 0.3351 ns | 0.6921 ns | 1.53 | 104 B |
| `AsterGeneratedDirect` | 8.858 ns | 0.0967 ns | 0.0904 ns | 0.88 | 104 B |
| `AutoMapper` | 39.279 ns | 0.5130 ns | 0.4798 ns | 3.91 | 104 B |
| `Mapperly` | 9.629 ns | 0.2156 ns | 0.3356 ns | 0.96 | 104 B |
| `HandWritten` | 10.058 ns | 0.2604 ns | 0.2894 ns | 1.00 | 104 B |

### Mapping — Nested 3-level DTO + 10-item List (`MappingNestedComparisonBenchmarks`)

| Method | Mean | Error | StdDev | Ratio | Allocated |
|---|---:|---:|---:|---:|---:|
| `AsterRuntime` | 161.36 ns | 3.158 ns | 4.216 ns | 1.78 | 928 B |
| `AsterInline` | 153.26 ns | 2.884 ns | 2.697 ns | 1.69 | 928 B |
| `AsterGenerated` | 116.67 ns | 1.532 ns | 1.358 ns | 1.29 | 928 B |
| `AsterGeneratedDirect` | 133.33 ns | 2.710 ns | 3.121 ns | 1.47 | 928 B |
| `AutoMapper` | 212.86 ns | 2.937 ns | 2.603 ns | 2.35 | 1144 B |
| `Mapperly` | 92.55 ns | 1.851 ns | 1.731 ns | 1.02 | 928 B |
| `HandWritten` | 90.64 ns | 1.776 ns | 1.661 ns | 1.00 | 928 B |

## Before/after (`Aster.Benchmarks` vs W0 Baseline [`baseline-bbf02f4`](baseline-bbf02f4/README.md))

Baseline captured at `bbf02f4c93164e1d42ea61ff8c84470cb9bd1af0` before Phase 6–9 optimisations (`DefaultJob`, Release, net10.0, i7-13700H, Balanced power plan). After = `21a2616`, same machine, SDK, runtime and job.

### Mediator Hot Path (`MediatorBenchmarks`)

| Method | Baseline Mean | Baseline Error | Baseline Allocated | After Mean | After Error | After StdDev | After Allocated | Interpretation |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `Send_NoBehavior` (Transient) | 41.08 ns | 0.742 ns | 248 B | 29.51 ns | 0.355 ns | 0.332 ns | 168 B | Faster (intervals do not overlap); −80 B |
| `Send_TwoBehaviors` (Transient) | 85.06 ns | 1.734 ns | 568 B | 66.27 ns | 0.789 ns | 0.738 ns | 400 B | Faster (intervals do not overlap); −168 B |
| `Publish_TwoHandlers` | 37.63 ns | 0.627 ns | 48 B | 31.56 ns | 0.494 ns | 0.642 ns | 48 B | Faster (intervals do not overlap); allocation unchanged |
| `Send_NoBehavior_Singleton` | — | — | — | 29.88 ns | 0.629 ns | 0.903 ns | 144 B | AC-P1 baseline shape |
| `Send_TwoBehaviors_Singleton` | — | — | — | 65.47 ns | 1.167 ns | 1.092 ns | 328 B | AC-P1: 328 − 144 = **184 B** ≤ 202 B ⇒ **pass** |

### Mapping (`MappingBenchmarks` & `MappingInlineBenchmarks` in `Aster.Benchmarks`)

`MappingBenchmarks` and `MappingInlineBenchmarks` belong to `tests/Benchmarks/Aster.Benchmarks` (not `Aster.Benchmarks.Comparison`); `MappingInlineBenchmarks` toggles `InlineNestedMaps = true` vs `false` on the `MappingBenchmarks` nested DTO + 10-item list scenario.

| Benchmark / Method | Baseline Mean | Baseline Error | Baseline Allocated | After Mean | After Error | After StdDev | After Allocated | Interpretation |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `MappingBenchmarks`: `Flat DTO (10 properties)` | 19.63 ns | 0.452 ns | 104 B | 17.35 ns | 0.280 ns | 0.262 ns | 104 B | Faster (intervals do not overlap) |
| `MappingBenchmarks`: `Nested DTO + List (10 items)` | 157.19 ns | 3.046 ns | 792 B | 134.97 ns | 2.656 ns | 2.485 ns | 792 B | Faster (intervals do not overlap) |
| `MappingInlineBenchmarks`: `InlineNestedMaps=True` | — | — | — | 132.2 ns | 2.60 ns | 2.31 ns | 792 B | Faster than `False` (intervals do not overlap) |
| `MappingInlineBenchmarks`: `InlineNestedMaps=False` | — | — | — | 138.3 ns | 1.54 ns | 1.44 ns | 792 B | Reference |

## Interpretation

- **Mediator hot path vs W0 baseline (same machine):** `Send` without behaviors 41.08 → 29.51 ns and 248 → 168 B; `Send` with two behaviors 85.06 → 66.27 ns and 568 → 400 B; `Publish` 37.63 → 31.56 ns. All three are faster with non-overlapping `Mean ± Error` intervals. AC-P1 behavior allocation budget passes (184 B ≤ 202 B).
- **Mediator vs other libraries:** allocation only (timings not conclusive, see caveat). ASTER allocates less than MediatR 12.5.0 in every scenario (168 vs 264 B, 400 vs 648 B, 48 vs 440 B). Mediator 3.0.2 allocates less than ASTER for `Send` (88 vs 168 B, 368 vs 400 B); ASTER allocates less for `Publish` (48 vs 112 B). ASTER's generated module does not change per-call allocation vs reflection registration (it removes the startup scan).
- **Mapping vs other libraries:** ASTER runtime, inline and generated are faster than AutoMapper 14.0.0 in both scenarios (non-overlapping intervals) and allocate less in the nested scenario (928 vs 1144 B). `AsterGeneratedDirect` on the flat DTO (8.858 ± 0.0967 ns) is faster than `HandWritten` (10.058 ± 0.2604 ns) and `Mapperly` (9.629 ± 0.2156 ns). In the nested scenario Mapperly (92.55 ns) and hand-written code (90.64 ns) are faster than every ASTER variant (best: `AsterGenerated` 116.67 ns).
- **`InlineNestedMaps` default:** inline is faster in both suites (comparison 153.26 ± 2.884 vs 161.36 ± 3.158 ns; `Aster.Benchmarks` 132.2 ± 2.60 vs 138.3 ± 1.54 ns, non-overlapping). Default stays `true` (no code change).
- **Observation (not a claim):** in the nested scenario `AsterGeneratedDirect` (133.33 ns) is slower than `AsterGenerated` via `IMapper` (116.67 ns); cause not investigated, tracked for rc.2.
- **Known scope limits (tech-design-p6-p9 §R1.12, §6.7):**
  - Single-machine micro-benchmarks without disk, network, or broker I/O; results depend on CPU, runtime, and DI container overhead. Balanced power plan; background OS load not controlled.
  - Mediator comparison timings are single-invocation measurements (see caveat) and are not used for speed claims.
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
