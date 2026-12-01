# Baseline benchmarks — `bbf02f4` (Wave 0, before any Phase 6–9 optimisation)

Captured with `pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks -Job default -Label baseline` on a clean checkout of
`integration/aster-p6` at `bbf02f4c93164e1d42ea61ff8c84470cb9bd1af0` (tech-design-p6-p9 §R1.12). BenchmarkDotNet 0.15.8,
default job, Release, net10.0 (.NET 10.0.12, X64 RyuJIT x86-64-v3), SDK 11.0.100. Full environment: [environment.md](environment.md).
Raw data: `*-report-full.json`; BenchmarkDotNet tables: `*-report-github.md`. Single developer machine, micro-benchmarks
without I/O; no claim beyond these conditions.

## Mediator (`MediatorBenchmarks`, transient handlers/behaviors, one scope)

| Method              | Mean     | Error    | StdDev   | Gen0   | Allocated |
|-------------------- |---------:|---------:|---------:|-------:|----------:|
| Send_NoBehavior     | 41.08 ns | 0.742 ns | 0.694 ns | 0.0197 |     248 B |
| Send_TwoBehaviors   | 85.06 ns | 1.734 ns | 1.927 ns | 0.0452 |     568 B |
| Publish_TwoHandlers | 37.63 ns | 0.627 ns | 0.556 ns | 0.0038 |      48 B |

Allocation delta two behaviors vs none at baseline: 568 B − 248 B = **320 B/op** (this benchmark resolves transient
behaviors, so the delta includes the two behavior instances). The AC-P1 regression test (§R1.12, singleton behaviors,
budget ≤ 184 B/op, +10% ⇒ 202 B) belongs to w1-mediator and must be shown red on this baseline before optimisation.

## Mapping (`MappingBenchmarks`)

| Method                       | Mean      | Error    | StdDev   | Gen0   | Allocated |
|----------------------------- |----------:|---------:|---------:|-------:|----------:|
| Flat DTO (10 properties)     |  19.63 ns | 0.452 ns | 1.075 ns | 0.0083 |     104 B |
| Nested DTO + List (10 items) | 157.19 ns | 3.046 ns | 3.508 ns | 0.0629 |     792 B |
