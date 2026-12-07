# Benchmarks & Performance Regression Guide — ASTER

Các báo cáo benchmark và đo tải chính thức của hệ sinh thái ASTER (trên máy trạm đơn lẻ, không suy diễn capacity production):

| Tài liệu | Phạm vi | Trạng thái |
|---|---|---|
| [Báo cáo Phase 13 (`report-p13.md`)](report-p13.md) | Dapper persistence: hot path ADO.NET (enqueue đơn, claim, mark batch, inbox, reschedule) A/B với `1.0.0-rc.4` — BDN `DefaultJob` ×3 và LoadHarness SQL Server/PostgreSQL thật; regression cấp phát claim SQL Server (RCA `SequentialAccess`) và đo lại sau sửa | Hiện hành (sau `1.0.0-rc.4`, chưa phát hành) |
| [Báo cáo Phase 12 (`report-p12.md`)](report-p12.md) | Prefetch mặc định RabbitMQ (6× rc.3), pipelining publisher C1/C2 vs `MassTransit`/`Wolverine`, Dapper vs EF Core trên SQL Server/PostgreSQL thật, enqueue BDN, outbox SQL Server ID theo clustered key (A/B soak), hồi quy Messaging/Mediator/Mapping | **Chính thức (`1.0.0-rc.4`)** |
| [Báo cáo Phase 11 (`report-p11.md`)](report-p11.md) | Load Harness P-core affinity (`rabbitmq.e2e` prefetch sweep `64..1024`, `outbox.*.enqueue-batch`, `inbox.sqlserver` `ADR-037`, `kafka.e2e`), Messaging BDN 5× (`12baef7`), A4 `Newtonsoft`, so sánh RabbitMQ thật C1/C2 vs `MassTransit`/`Wolverine`, tối ưu vi mô & Cold Start Step 5.3 | **Chính thức (`1.0.0-rc.3`)** |
| [Báo cáo Phase 10 (`report-p10.md`)](report-p10.md) | Load Harness (`RabbitMQ`, `Kafka`, `Redis`, `SQL Server`, `PostgreSQL`, `MongoDB` Outbox/Inbox), Messaging BDN (`A1`–`A4`, `B1`–`B2`, 5 lần lặp), Mediator (`ResolveOnce`, `ScopePerRequest`, `Foundatio`, `Wolverine`), Mapping (7 kịch bản, kèm `Mapster`/`Mapster.Tool`), Cold Start (14 case), Lỗi tìm ra & Còn mở | Tham chiếu (`1.0.0-rc.2`) — thay thế mục Mediator của `report-p6.md` |
| [Báo cáo Phase 6–9 (`report-p6.md`)](report-p6.md) | Baseline trước/sau `Aster.Benchmarks` (W0 → `21a2616`) và Mapping `Flat10`/`Nested` | Lịch sử (`1.0.0-rc.1`); phần `MediatorComparisonBenchmarks` đã **superseded** bởi `report-p10.md` |
| [Baseline W0 (`baseline-bbf02f4/`)](baseline-bbf02f4/README.md) | Số đo gốc BenchmarkDotNet tại commit `bbf02f4` trước tối ưu Phase 6–9 | Baseline lịch sử |

---

## 1. Environment, Affinity & Power Rules (`environment.md`)

Every benchmark and load run records an `environment.md` (and/or JSON `environment` block) via `eng/scripts/bench.ps1`, `eng/scripts/load.ps1`, and `eng/Aster.BenchTools`. Before running measurements, enforce these rules:

1. **Idle machine & sequential execution:**
   - Run `dotnet build-server shutdown` before measuring.
   - Never run parallel builds, test suites, Docker containers, or other benchmarks at the same time.
   - Keep `Commit` clean (check `environment.md` for the uncommitted-changes warning).
2. **Power source & thermal state:**
   - **Plugged into AC power** (`Power source (AC/Battery)` in `environment.md` must show `AC`; never trust measurements taken on battery).
   - **High performance power plan** (`Power plan` recorded via `powercfg /getactivescheme` on Windows; avoid `Balanced` / `Power saver` when comparing runs).
   - **Laptop lid open / no Modern Standby:** Do not measure right after waking from sleep/Modern Standby (observed in Phase 10/11 to inflate `Baseline_StjDirect` from ~225–237 ns to 350–384 ns).
3. **CPU topology & P-core affinity (`-Affinity auto`):**
   - On hybrid CPUs (e.g., Intel P-cores + E-cores), `eng/Aster.BenchTools` resolves `-Affinity auto` to the P-core logical mask (`0xFFF` on 6P/12T) and passes `--affinity <decimal>` to BenchmarkDotNet or sets `Process.ProcessorAffinity` in `Aster.LoadHarness`.
   - Use `-Affinity auto` (default) for all comparable runs; use `-Affinity none` or an explicit non-zero hex mask (e.g., `0xFFF`) only for diagnostic experiments.
   - Note: On systems with >64 logical CPUs, affinity/topology covers processor group 0; in `Aster.LoadHarness`, Docker container CPUs are pinned to `2 CPU` (`2 GiB` RAM, and `MSSQL_MEMORY_LIMIT_MB` defaults to `1280` MiB = `5/8` of container memory — lowered from `1536` MiB after Phase 12 §6 showed `1536` MiB in a `2 GiB` cgroup is marginal for SQL errors `701`/`596`, configurable via `--sql-memory-mb`) and are not affinity-pinned to host P-cores. In `rabbitmq.e2e`, omitting `--prefetch` / `-Prefetch` uses the library default (`auto`), whereas explicit numeric values (e.g., `-Prefetch 256` below) override it.
4. **SDK & runtime pinning:**
   - Run from the repository root so `global.json` pins the .NET SDK; BenchmarkDotNet scripts run in `Release` targeting `net10.0`.
   - Compare numbers **only between runs on the same physical machine and configuration** — workstation numbers are never production capacity claims.

---

## 2. How to Run Benchmarks, Load Tests & Regression Checks

### 2.1 Microbenchmarks (`eng/scripts/bench.ps1`)

```powershell
# Isolated repeated run (recommended: -Repeat 3 or 5 with fixed seed)
pwsh eng/scripts/bench.ps1 `
  -Project Aster.Benchmarks.Messaging `
  -Job default `
  -Filter '*.A?Aster*' `
  -Label run `
  -Affinity auto `
  -Repeat 5 `
  -Seed 20261203
```

- Quick dry smoke check (CI parity/smoke only, not valid for perf comparisons):
  ```powershell
  pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks.Messaging -Job dry -Filter '*.A?Aster*' -Label smoke
  ```
- Artifacts are written to `artifacts/bench/<Label>-<sha>/`:
  - `summary.json` / `summary.md` (median, min–max, spread, and `Baseline_StjDirect` drift warnings)
  - `environment.md` (CPU, hybrid mask, affinity, power plan/source, SDK, OS, commit)
  - Raw `*-report-full.json` and `*-report-github.md`

### 2.2 Load Harness (`eng/scripts/load.ps1`)

Requires Docker Desktop / Engine running.

```powershell
pwsh eng/scripts/load.ps1 `
  -Scenario rabbitmq.e2e,kafka.e2e `
  -Label after `
  -Messages 100000 `
  -Warmup 5000 `
  -PayloadBytes 512 `
  -Producers 16 `
  -ConsumerConcurrency 16 `
  -Prefetch 256 `
  -Repeat 3 `
  -Affinity auto
```

- Quick smoke run (not official, outputs under `artifacts/load/smoke-<sha>/`):
  ```powershell
  pwsh eng/scripts/load.ps1 -Scenario rabbitmq.e2e -Smoke
  ```
- Official artifacts are written to `artifacts/load/<sha>/summary.json` (plus per-scenario `.jsonl`) and `docs/benchmarks/load-<label>-<sha>.md`.

### 2.3 Store Baselines & Compare Runs (`eng/scripts/perf-compare.ps1`)

Store a baseline `summary.json` (BDN, LoadHarness, or both) keyed by commit SHA under `artifacts/perf-baselines/<commit>/`:

```powershell
# Store BDN micro summary + environment.md
pwsh eng/scripts/perf-compare.ps1 -Action Store -InputPath artifacts/bench/run-7449669 -Commit 7449669

# Add LoadHarness summary for the same commit
pwsh eng/scripts/perf-compare.ps1 -Action Store -LoadPath artifacts/load/7449669/summary.json -Commit 7449669
```

Compare a candidate run against a stored baseline (or direct `summary.json` paths / directories):

```powershell
pwsh eng/scripts/perf-compare.ps1 `
  -Action Compare `
  -Baseline 7449669 `
  -Candidate artifacts/bench/run-abc1234 `
  -MicroThresholdPct 5 `
  -LoadThresholdPct 10 `
  -ControlThresholdPct 20 `
  -RequireControl `
  -OutDir artifacts/perf-compare
```

- Useful options:
  - `-MicroBaseline` / `-MicroCandidate` / `-LoadBaseline` / `-LoadCandidate`: compare separate micro and load files in one invocation.
  - `-OutputFormat Both|Markdown|Json|None`: controls stdout (`Both` prints Markdown table + JSON block; `Json` emits pure JSON).
  - `-OutDir <dir>`: writes `perf-compare.md` and `perf-compare.json`.
  - `-RequireControl`: requires `Baseline_StjDirect` to be present in micro runs (otherwise `INVALID`).
  - `-AllowMissing`: allows baseline benchmarks or load scenarios missing from the candidate (emits warnings instead of marking `INVALID`).
  - `-AllowDifferentMachine`: bypasses the same-CPU / same-OS validation guard (not recommended for regression gating).

---

## 3. How to Read Comparison Results

`eng/scripts/perf-compare.ps1` produces a Markdown report (`perf-compare.md`), structured JSON (`perf-compare.json`), and a deterministic exit code:

| Status | Exit Code | Meaning |
|---|---:|---|
| `PASS` | `0` | Machine & control checks valid; zero regressions and zero failed load scenarios. |
| `REGRESSION` | `1` | Machine & control checks valid; at least one benchmark/scenario regressed or failed. |
| `INVALID` | `2` | Noisy machine (`Baseline_StjDirect` outside `±20%`), CPU/OS mismatch, missing required control, missing baseline items (unless `-AllowMissing`), or invalid/unmatched inputs. Do **not** treat as pass or fail. |
| `TOOLING_ERROR` | `3` | Tooling or invocation error (missing required arguments, bad paths, or I/O write failure). Do **not** promote baselines on exit `2` or `3`. |

### 3.1 Regression & Statistical Rules

1. **Noisy-machine control gate (`Baseline_StjDirect`):**
   - `A4AsterSerializerBenchmarks.Baseline_StjDirect` measures direct `System.Text.Json.JsonSerializer.SerializeToUtf8Bytes` without ASTER code.
   - If `Baseline_StjDirect` median differs by more than **`±20%`** between baseline and candidate (or is present in only one run, or missing when `-RequireControl` is set), the entire comparison is marked **`INVALID`** (exit `2`).
   - Also pay attention to intra-run warnings emitted by `Aster.BenchTools` when `Baseline_StjDirect` spread exceeds 20% across repeats.
2. **Non-overlapping Min–Max + Median Threshold:**
   - **Microbenchmarks (BDN, lower `MeanNs` is better):** Flagged as `REGRESSION` **only** when both conditions hold:
     1. Min–max ranges across repeats do **not** overlap (`candidate.minMeanNs > baseline.maxMeanNs`), **and**
     2. Median slowdown exceeds `-MicroThresholdPct` (default **`5%`**).
   - **LoadHarness (higher `Msg/s` is better):** Flagged as `FAILED` if the candidate scenario failed or lost messages (`totalMissing > 0`), or `REGRESSION` **only** when:
     1. Min–max `Msg/s` ranges do **not** overlap (`candidate.maxMsgPerSec < baseline.minMsgPerSec`), **and**
     2. Median throughput drop exceeds `-LoadThresholdPct` (default **`10%`**).
   - **Reported but not gated:** Microbenchmark allocations (`Alloc (B -> C)`) and LoadHarness `p50` / `p99` latencies (`p50 ms (B -> C)`, `p99 ms (B -> C)`), along with `totalDuplicates`, are reported for visibility in Markdown and JSON, but are **not** regression-gated (gating applies only to BDN `MeanNs` and LoadHarness `Msg/s`, status allowlist `PASSED` / `PASSED_NO_CONSUMER`, and `totalMissing == 0`).
   - **Row verdicts:**
     - `REGRESSION` / `FAILED`: non-overlapping slowdown above threshold (or failed load run).
     - `IMPROVED`: non-overlapping speedup above threshold.
     - `OVERLAPPING`: min–max intervals overlap — statistically inconclusive, not a regression.
     - `PASS`: disjoint but within threshold (or no regression).
     - `INVALID`: overall run comparison was invalidated (noisy `Baseline_StjDirect` control, machine mismatch, or invalid metrics/baseline).
     - `CONTROL_PASS` / `CONTROL_INVALID`: control benchmark (`Baseline_StjDirect`) row status.
   - For single-run (`-Repeat 1`) BDN reports where `min == median == max`, also verify that `Mean ± Error` (99.9% CI) intervals do not overlap before drawing conclusions.

---

## 4. CI Nightly / Manual Performance Workflow (`.github/workflows/perf.yml`)

- **Triggers:** `workflow_dispatch` (manual, with inputs for `job`, `repeat`, `run_load`, `micro_threshold_pct`, `load_threshold_pct`, `update_baseline`, `bootstrap_baseline`) and nightly `schedule` (`0 2 * * *` UTC).
- **Runner:** Fixed self-hosted Linux runner label `[self-hosted, linux, x64, aster-perf]` with non-canceling serial `concurrency` (`perf-self-hosted-linux`) so runs never overlap on the same host. The runner must have the GitHub CLI (`gh`) installed and on `PATH`.
- **Reduced Suite:**
  1. `eng/scripts/bench.ps1 -Project Aster.Benchmarks.Messaging -Job short -Filter '*.A?Aster*' -Affinity auto -Repeat 3` (`A1`–`A4`, including `Baseline_StjDirect`).
  2. `eng/scripts/load.ps1 -Scenario rabbitmq.e2e -Messages 20000 -Warmup 2000 -Producers 8 -ConsumerConcurrency 8 -Prefetch 256 -Repeat 3 -MaxDuration 300s -Affinity auto` (when `run_load` is enabled / nightly). When `run_load=false`, the workflow passes micro-only inputs (`-MicroBaseline` / `-MicroCandidate`) so the comparison does not go `INVALID` due to missing load data.
- **Artifacts & Baseline:** Uploads `perf-run-<run_number>` and `perf-compare-<run_number>`, locates `perf-baseline-linux-x64` from the latest non-expired successful `main` workflow run, runs `perf-compare.ps1 -RequireControl`, posts the Markdown table to `$GITHUB_STEP_SUMMARY`, and updates `perf-baseline-linux-x64` on `main` only upon manual promotion (`update_baseline=true` with `run_load=true`) or explicit initial bootstrap (`workflow_dispatch` with `bootstrap_baseline=true` and `run_load=true` when no baseline exists). Scheduled runs never silently auto-bootstrap an expired/missing baseline (`90`-day artifact retention): if no baseline is found, the job emits a `::warning::` and skips seeding until `workflow_dispatch` is run with `bootstrap_baseline=true`. Baselines are never promoted on `INVALID` (exit `2`) or `TOOLING_ERROR` (exit `3`).
