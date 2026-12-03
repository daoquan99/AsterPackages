# Báo cáo Benchmark & Load — Phase 11 (`1.0.0-rc.3`)

> **Trạng thái:** Báo cáo tổng hợp chính thức Phase 11 (`2026-12-03` – `2026-12-04`), đối chiếu toàn bộ số đo thô (JSON / JSONL / BDN full JSON / Docker stats) qua các bước Step 4A (`12baef7`), Step 4B (`12baef7`), Step 5.1 (`dcb477f`), Step 5.2 (`ccaef79`), Step 5.3 (`15b7951`) và ma trận `PublisherChannelCount` (`R11-03`, `0fd985a`) trên nhánh `integration/aster-p6`.
> **Giới hạn phạm vi:** Toàn bộ số đo thực hiện trên **một máy trạm duy nhất** (với Docker Desktop / WSL2 cho các kịch bản broker & DB). **Không** suy diễn thành năng lực (capacity) môi trường production phân tán; chỉ dùng để so sánh trước/sau hoặc đối chiếu giữa các thư viện trên cùng máy và cùng cấu hình (`ADR-024`, `ADR-025`, `ADR-030`, `R11-01`).

---

## 1. Môi trường đo & Kiểm soát phần cứng

| Thành phần | Giá trị thực tế |
|---|---|
| **CPU** | 13th Gen Intel(R) Core(TM) i7-13700H (14 physical / 20 logical cores: **6P/12T** P-mask `0xFFF`, **8E/8T** E-mask `0xFF000`, max `2400 MHz`) |
| **Ghim Affinity (`--affinity auto`)** | Tự động phát hiện CPU lai và ghim vào P-cores `0xFFF` (`BDN --affinity 4095`; `Aster.LoadHarness` `ProcessAffinity = 0xFFF`) |
| **RAM** | 31.7 GiB (`31.69 GiB`) |
| **Hệ điều hành** | Windows 11 (`Microsoft Windows 10.0.26300`, X64) |
| **Power plan & Nguồn** | High performance (`8c5e7fda-e8bf-4a96-9a85-a6e23a8c635c`), AC `100%` |
| **.NET SDK / Runtime** | `.NET SDK 11.0.100` (pin bởi `global.json`), Target `.NET 10.0.12` (X64 RyuJIT) |
| **BenchmarkDotNet** | `0.15.8` (`DefaultJob`, Seed `20261203`, `[GcServer(false)]`, `[GcConcurrent(false)]`) |
| **Docker Desktop / Engine** | `27.2.0`, API `1.47`, WSL2 Kernel `5.15.153.1-microsoft-standard-WSL2`, Docker RAM `15.47 GiB` |
| **Giới hạn container (Load)** | **2 CPU** (`NanoCPUs=2000000000`), **2 GiB RAM** (`Memory=2147483648`; `MSSQL_MEMORY_LIMIT_MB=2048` cho SQL Server), Testcontainers Ryuk bật |
| **Container images (pin digest)** | `rabbitmq:4.1-management` (`rabbitmq@sha256:abcf6bc2eb4ff990bf041e605c485938739c5c98c513e0bc30a0ae9d0664be45`)<br>`confluentinc/cp-kafka:7.9.0` (`confluentinc/cp-kafka@sha256:02170e46da5c36b1581cd42ebfbf2a55edae6348c62bc772bc2166841db745b2`)<br>`mcr.microsoft.com/mssql/server:2022-CU20-ubuntu-22.04` (`mcr.microsoft.com/mssql/server@sha256:7c29dfbac885ad7519e219c7fe4aee0e67283e21a10e9c252d13b0fbde1866f8`)<br>`postgres:17-alpine` (`postgres@sha256:6f30057d31f5861b66f3545d4821f987aacf1dd920765f0acadea0c58ff975b1`)<br>`mongo:8.0` (`mongo@sha256:479e85ced54ffb8a40dade1dcde2da2a9ae858515b9415e9cc54bfb8f0575d01`) |
| **Thư viện đối chứng** | `MassTransit.RabbitMQ` / `MassTransit` `8.5.12`, `WolverineFx` / `WolverineFx.RabbitMQ` `6.67.0`, `MediatR` `12.5.0`, `Mediator` (`martinothamar`) `3.0.2`, `Foundatio.Mediator` `1.3.3`, `AutoMapper` `14.0.0`, `Riok.Mapperly` `4.3.1`, `Mapster` `10.0.14`, `Newtonsoft.Json` `13.0.4` |

---

## 2. Phương pháp đo & Quy tắc trung thực thống kê

1. **Quy tắc kết luận nghiêm ngặt (không suy diễn khi khoảng chồng lấn):**
   - **Load tests (`Aster.LoadHarness`) & BDN lặp nhiều process (`--repeat 3` hoặc `--repeat 5`):** Báo cáo **Median** kèm khoảng **`Min–Max`** của các lần lặp (`Median (Min–Max)`), cùng `p50` / `p90` / `p99` / `max` latency, `Client CPU%`, `Allocated B/msg`, GC (`Gen0/Gen1/Gen2`), `Missing`, `Duplicates` (và Docker Peak CPU/MEM ở các kịch bản đo `docker stats`). **Chỉ kết luận nhanh hơn / thấp hơn khi khoảng `Min–Max` hoàn toàn không chồng lấn**; hễ hai khoảng chồng lấn thì ghi rõ **"chồng lấn -> không khẳng định cải thiện có ý nghĩa thống kê"** (hoặc *"inconclusive"*).
   - **BenchmarkDotNet (`DefaultJob`):** Báo cáo **`Median`** (median của `Median` qua các lần lặp), **`Mean ± Error`** (`medianMeanNs ± medianErrorNs` trích từ `summary.json`, trong đó `Error` là median của nửa khoảng tin cậy `99.9%` qua các lần lặp; mọi kết luận tách biệt đều được kiểm chứng chéo với `Error` của chính lần lặp median và không làm thay đổi bất kỳ kết luận nào), **`Min–Max` Mean** qua các lần lặp và **`Allocated`**. Khi so sánh hai phương thức hoặc trước/sau, yêu cầu **cả `Min–Max` (qua các process độc lập) lẫn `Mean ± Error` không chồng lấn** để kết luận tốc độ; nếu `Min–Max` không chồng nhưng `Mean ± Error` có chồng (hoặc ngược lại), báo rõ cả hai điều kiện.
2. **Kỷ luật thực thi:**
   - Mọi lượt đo đều chạy tuần tự (`dotnet build-server shutdown` trước khi đo, không có container hoặc build khác chạy song song).
   - Toàn bộ số liệu trong báo cáo này được kiểm chứng trực tiếp từ file JSON / JSONL / log gốc trong `artifacts/`.

---

## 3. Danh mục Artifact thô đã kiểm chứng

| Nhóm đo | Commit | Đường dẫn tương đối (`artifacts/...`) | Nội dung |
|---|---|---|---|
| **Step 4A — Load (15 cấu hình)** | `12baef7` | `artifacts/p11-step4/load/{rmq-sep-false-p64,rmq-sep-true-p64,rmq-sep-true-p256,rmq-sep-true-p512,rmq-sep-true-p1024}/rabbitmq.e2e.jsonl`<br>`artifacts/p11-step4/load/docker-stats-rmq-sep-*.log`<br>`artifacts/p11-step4/load/outbox-{postgresql,mongodb}-enqueue-batch/*.jsonl`<br>`artifacts/p11-step4/load/outbox-sqlserver-enqueue-batch/*.jsonl`<br>`artifacts/p11-step4/load/outbox-sqlserver-enqueue-batch-rerun/*.jsonl`<br>`artifacts/p11-step4/load/inbox-sqlserver-{insert-first,check-first}/inbox.sqlserver.jsonl`<br>`artifacts/p11-step4/load/outbox-{sqlserver-kafka,sqlserver-rabbitmq,postgresql-rabbitmq,mongodb-rabbitmq}/*.jsonl`<br>`artifacts/p11-step4/load/kafka-e2e/kafka.e2e.jsonl` | 15 cấu hình tải (`43` lượt gốc + `2` rerun + `5` log `docker stats`) |
| **Step 4A — Chẩn đoán SQL Batch** | `12baef7` | `artifacts/p11-step4/diag-sql-batch/outbox.sqlserver.enqueue-batch.jsonl`<br>`artifacts/p11-step4/diag-sql-batch-100k/outbox.sqlserver.enqueue-batch.jsonl` | 2 lượt chẩn đoán SQL Server batch enqueue (10k và 100k) |
| **Step 4B — Messaging BDN (5×)** | `12baef7` | `artifacts/p11-step4/bench-messaging/summary.json`<br>`artifacts/p11-step4/bench-messaging/environment.md`<br>`artifacts/p11-step4/bench-messaging/runs/run-0{1..5}-*/results/*-report-full.json` | 50/50 BDN runs (`A1`–`A4`, `B1`–`B2`, 32 method rows); bản gốc tại `artifacts/bench/run-12baef7/` (trùng hash SHA-256 `summary.json`) |
| **Step 5.1 — SQL Server Batch Fix** | `dcb477f` | `artifacts/p11-step5/load/outbox-sqlserver-enqueue-batch/outbox.sqlserver.enqueue-batch.jsonl`<br>`artifacts/p11-step5/load/outbox-sqlserver-enqueue-batch/summary.md` | 3/3 PASS sau khi bật `EnableRetryOnFailure()` cho scenario harness |
| **Step 5.2 Part 1 — A4 Serializer (5×)** | `ccaef79` | `artifacts/p11-step5/bench-a4/summary.json`<br>`artifacts/p11-step5/bench-a4/environment.md`<br>`artifacts/p11-step5/bench-a4/runs/run-0{1..5}-A4AsterSerializerBenchmarks/results/*-report-full.json` | 14 method rows (gồm `Newtonsoft` và `Baseline_StjDirect`); bản gốc tại `artifacts/bench/w5-a4-ccaef79/` (trùng hash) |
| **Step 5.2 Part 2 — C1 & C2 RabbitMQ (30×)** | `ccaef79` | `artifacts/p11-step5/load/compare-wave2/schedule-and-run.log`<br>`artifacts/p11-step5/load/compare-wave2/compare.rabbitmq.{e2e,mediator}.{aster,masstransit,wolverine}/*.jsonl`<br>`artifacts/p11-step5/load/compare-wave2/compare.rabbitmq.*/run-0{1..5}/*.jsonl` | 6 kịch bản × 5 lặp = 30 run trên `rabbitmq:4.1-management` |
| **Step 5.2 Continuation — C1/C2 `PublisherChannelCount` × `Prefetch` (60×)** | `0fd985a` | `artifacts/p11-step5/load/compare-wave2-pubchan/schedule-and-run.log`<br>`artifacts/p11-step5/load/compare-wave2-pubchan/c{1,2}-p{64,1024}-ch{16,32,64}/*.jsonl`<br>`artifacts/p11-step5/load/compare-wave2-pubchan/c{1,2}-p{64,1024}-ch{16,32,64}/run-0{1..5}/*.jsonl` | 12 cấu hình × 5 lặp = 60 run (`Seed = 20261204`) kiểm định `PublisherChannelCount` (`16/32/64`) × `Prefetch` (`64/1024`) |
| **Step 5.3 — Before/After Micro & ColdStart** | `ccaef79` vs `15b7951` | `artifacts/p11-step5/micro-before/coldstart-before.md`<br>`artifacts/p11-step5/micro-after/coldstart-after.md`<br>`artifacts/p11-step5/micro-before/mediator/{summary.json,environment.md}`<br>`artifacts/p11-step5/micro-after/mediator/{summary.json,environment.md}`<br>`artifacts/p11-step5/micro-after/messaging/{summary.json,environment.md}` | Mediator 3× (30 rows), Messaging 5× (36 rows), ColdStart 20× (14 cases); bản gốc tại `artifacts/bench/w5-micro-*` (trùng hash) |

---

## 4. Kiểm tra Baseline & Đối chứng (`Baseline_StjDirect` và Host Drift)

Việc ghi nhận biến động nền của máy trạm là **bắt buộc** để tránh kết luận nhầm do trôi nhịp CPU/OS giữa các cửa sổ đo khác thời điểm:

### 4.1. Đối chứng `A4AsterSerializerBenchmarks.Baseline_StjDirect` (5 lần lặp, P-core `0xFFF`)

| Đợt đo | Commit | Median Mean ± Error | Median (`medianNs`) | Min–Max Mean | Spread | Alloc | Cảnh báo drift (`summary.json`) |
|---|---|---:|---:|---:|---:|---:|---|
| **Step 4B** (`bench-messaging`) | `12baef7` | **222.32 ± 4.25 ns** | 221.49 ns | 219.09 – 225.71 ns | 3.02% | 232 B | `0` warnings (`220.58 / 222.32 / 225.71 / 223.00 / 219.09 ns`) |
| **Step 5.2 Part 1** (`bench-a4`) | `ccaef79` | **220.28 ± 4.28 ns** | 218.90 ns | 216.65 – 226.35 ns | 4.48% | 232 B | `0` warnings (`219.57 / 220.28 / 226.35 / 216.65 / 224.93 ns`) |
| **Step 5.3 After** (`micro-after/messaging`) | `15b7951` | **236.50 ± 4.32 ns** | 236.68 ns | **234.20 – 272.99 ns** | 16.56% | 232 B | `0` warnings (<20%), **nhưng chậm hơn ~+6.4% không chồng lấn** (`234.20 > 225.71 ns`; Run 3 đạt `272.99 ns`) |

### 4.2. Đối chứng ở Step 5.3 Mediator & Cold Start

- **Step 5.3 Mediator (`micro-before/mediator` vs `micro-after/mediator`):** Các đối chứng bên thứ ba trong cửa sổ **After** đều có xu hướng chậm hơn cửa sổ **Before**:
  - `Send_NoBehavior_Mediator` (`Mediator 3.0.2`): `32.62` (`31.91–35.11 ns`) → `37.58` (`37.55–40.30 ns`) (**chậm hơn +15.2%, không chồng lấn**).
  - `Send_TwoBehaviors_MassTransit` (`ResolveOnce`): `23.90` (`23.55–26.04 µs`) → `26.12` (`26.12–27.23 µs`) (**chậm hơn +9.3%, không chồng lấn**).
  - `Send_NoBehavior_MassTransit` (`ScopePerRequest`): `23.47` (`20.27–23.58 µs`) → `24.78` (`23.94–25.44 µs`) (**chậm hơn +5.6%, không chồng lấn**).
  - `Send_TwoBehaviors_MassTransit` (`ScopePerRequest`): `24.42` (`24.34–26.21 µs`) → `26.95` (`26.49–27.79 µs`) (**chậm hơn +10.4%, không chồng lấn**).
- **Step 5.3 Messaging (`p11-step4/bench-messaging` vs `p11-step5/micro-after/messaging`):** Ngoài `Baseline_StjDirect` tăng `+6.4%`, các `NoiseFloor` và đối chứng đều tăng trong cửa sổ After (`A1.NoiseFloor` `9.71 → 13.26 ns`, `A2.NoiseFloor` `0.40 → 0.57 ns`, `B1.MassTransit.Default` `123.66 → 142.06 µs`, `B2.Wolverine` `46.08 → 53.06 µs` — đều không chồng lấn). Do đó, mọi kết luận so sánh Step 5.3 Messaging phải tính tới mức trôi nền `~+6%..+15%` này.
- **Step 5.3 Cold Start (`coldstart-before.md` vs `coldstart-after.md`):** Toàn bộ 10 case đối chứng (`handwritten`, `mapperly`, `mapster-tool`, `automapper`, `mapster`, `martinothamar`, `mediatr`, `foundatio`, `masstransit`, `wolverine`) đều **chậm hơn `+10.4%`–`+32.2%`** trong lần chạy After (`mapping.handwritten` `7.423 → 8.198 ms`, `mapping.mapperly` `7.553 → 9.498 ms`, `mapping.automapper` `70.947 → 90.149 ms`, `mapping.mapster` `67.939 → 89.819 ms`, `mediator.mediatr` `33.956 → 40.040 ms`). Cải thiện của `mapping.aster-generated` (`26.678 → 16.905 ms`) xảy ra **ngược chiều** với trôi nền chậm này.

---

## 5. Step 4A — Load Harness (15 cấu hình trên `12baef7`)

Tất cả chạy tuần tự với `--messages 100000 --warmup 5000 --payload-bytes 512 --producers 16 --repeat 3 --max-duration 1800s --affinity auto` (trừ nhóm `outbox.sqlserver.enqueue-batch` lỗi lần đầu — xem §7 cho bản sửa Step 5.1).

### 5.1. Bảng tổng hợp 15 cấu hình Step 4A

| Nhóm | Cấu hình / Kịch bản | Đạt | Msg/s Median (Min–Max) | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) | Alloc (B/msg) | CPU% | Thiếu / Trùng | Nguồn JSONL (`artifacts/p11-step4/load/...`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **1. RabbitMQ E2E** | `rmq-sep-false-p64` | 3/3 | **11,499.1** (9,948.2–11,902.9) | 4,124.67 | 5,103.62 | 5,464.06 | 5,521.12 | 7,878 | 6.5% | 0 / 0 | `rmq-sep-false-p64/rabbitmq.e2e.jsonl` |
| **1. RabbitMQ E2E** | `rmq-sep-true-p64` | 3/3 | **10,684.9** (9,139.9–11,328.7) | 4,481.02 | 5,939.20 | 6,201.34 | 6,251.20 | 7,790 | 5.6% | 0 / 0 | `rmq-sep-true-p64/rabbitmq.e2e.jsonl` |
| **1. RabbitMQ E2E** | `rmq-sep-true-p256` | 3/3 | **21,106.5** (19,277.8–21,496.3) | 1,779.71 | 2,066.43 | 2,117.63 | 2,143.89 | 7,842 | 10.8% | 0 / 0 | `rmq-sep-true-p256/rabbitmq.e2e.jsonl` |
| **1. RabbitMQ E2E** | `rmq-sep-true-p512` | 3/3 | **21,316.0** (19,995.5–22,051.7) | 943.10 | 1,460.22 | 1,570.82 | 1,631.41 | 7,859 | 11.9% | 0 / 0 | `rmq-sep-true-p512/rabbitmq.e2e.jsonl` |
| **1. RabbitMQ E2E** | `rmq-sep-true-p1024` | 3/3 | **22,156.7** (21,477.9–25,039.8) | **197.89** | **449.02** | **495.10** | **561.73** | 7,958 | 14.9% | 0 / 0 | `rmq-sep-true-p1024/rabbitmq.e2e.jsonl` |
| **2. Enqueue-Batch** | `outbox.sqlserver.enqueue-batch` | **0/1** | FAILED (`DbUpdateException`, 50.57s) | — | — | — | — | — | — | 100k / 0 | `outbox-sqlserver-enqueue-batch/outbox.sqlserver.enqueue-batch.jsonl` |
| **2. Enqueue-Batch** | `outbox.postgresql.enqueue-batch` | 3/3 | **8,945.5** (7,944.0–9,249.5) | 183.04 | 252.67 | 311.81 | 378.51 | 42,970 | 7.6% | 0 / 0 | `outbox-postgresql-enqueue-batch/outbox.postgresql.enqueue-batch.jsonl` |
| **2. Enqueue-Batch** | `outbox.mongodb.enqueue-batch` | 3/3 | **22,713.7** (18,216.7–23,253.4) | 78.21 | 100.48 | 158.46 | 192.58 | 9,292 | 3.9% | 0 / 0 | `outbox-mongodb-enqueue-batch/outbox.mongodb.enqueue-batch.jsonl` |
| **3. Inbox SQL** | `inbox.sqlserver` (`insert-first`, 20% dup) | 3/3 | **1,598.1** (1,515.3–1,606.3) | 11,419.65 | 11,583.49 | 11,878.40 | 11,942.53 | 128,157 | 7.0% | 0 / 60,000 | `inbox-sqlserver-insert-first/inbox.sqlserver.jsonl` |
| **3. Inbox SQL** | `inbox.sqlserver` (`check-first`, 20% dup) | 3/3 | **1,444.4** (1,407.5–1,473.5) | 13,352.96 | 13,844.48 | 13,975.55 | 14,021.05 | 133,481 | 7.0% | 0 / 60,000 | `inbox-sqlserver-check-first/inbox.sqlserver.jsonl` |
| **4. Outbox Drain** | `outbox.sqlserver.kafka` *(drain)* | 3/3 | **2,236.9** (2,098.9–2,334.8) | 46,989.31 | 47,906.82 | 48,300.03 | 48,390.36 | 16,214 | 0.8% | 0 / 0 | `outbox-sqlserver-kafka/outbox.sqlserver.kafka.jsonl` |
| **4. Outbox Drain** | `outbox.sqlserver.rabbitmq` *(drain)* | 3/3 | **2,640.7** (2,623.3–2,799.5) | 42,401.79 | 47,251.46 | 48,562.18 | 48,901.37 | 11,747 | 1.2% | 0 / 0 | `outbox-sqlserver-rabbitmq/outbox.sqlserver.rabbitmq.jsonl` |
| **4. Outbox Drain** | `outbox.postgresql.rabbitmq` *(drain)* | 3/3 | **2,412.3** (2,306.9–2,631.7) | 41,353.22 | 42,532.86 | 42,795.01 | 42,909.08 | 9,087 | 0.9% | 0 / 0 | `outbox-postgresql-rabbitmq/outbox.postgresql.rabbitmq.jsonl` |
| **4. Outbox Drain** | `outbox.mongodb.rabbitmq` *(drain)* | 3/3 | **3,001.6** (2,542.0–3,126.8) | 73,531.39 | 100,532.22 | 106,037.25 | 106,704.79 | 13,432 | 1.1% | 0 / 0 | `outbox-mongodb-rabbitmq/outbox.mongodb.rabbitmq.jsonl` |
| **5. Kafka E2E** | `kafka.e2e` (`linger=5ms, lz4`) | 3/3 | **44,413.0** (44,064.0–44,522.7) | 33.86 | 56.51 | 75.39 | 96.64 | 11,453 | 11.9% | 0 / 0 | `kafka-e2e/kafka.e2e.jsonl` |

*(Ghi chú: Toàn bộ file JSONL của `Aster.LoadHarness` xuất `latencyP50Ms`, `latencyP90Ms`, `latencyP99Ms`, `latencyMaxMs` — không có trường `p95`. Với `inbox.sqlserver`, `expectedMessages = 80,000` duy nhất + `20,000` trùng lặp cố ý mỗi lượt (`--inbox-duplicates 0.2`) → tổng `60,000` duplicate qua 3 lượt và `0` thiếu. Trong `outbox-sqlserver-enqueue-batch-rerun/`, Run 1 PASS ở `4,898.8 msg/s` (`p50 313.86 ms`, `p99 566.27 ms`, `37,778 B/msg`), Run 2 FAIL sau `18.39s` với `InvalidOperationException` gợi ý `EnableRetryOnFailure()`; hai lượt chẩn đoán `diag-sql-batch` (10k) và `diag-sql-batch-100k` (100k) lần lượt đạt `4,286.7` và `4,965.8 msg/s`.)*

### 5.2. Quét Prefetch RabbitMQ E2E (`R11-01`) & Tài nguyên Container (`docker stats`)

| Cấu hình | Msg/s Median (Min–Max) | p50 (Min–Max, ms) | p99 (Min–Max, ms) | GC tổng (Gen0/1/2) | Docker Peak CPU | Docker Peak MEM (/ 2 GiB) | Log `docker stats` |
|---|---:|---:|---:|---:|---:|---:|---|
| `sep=false, p64` | 11,499.1 (9,948.2–11,902.9) | 4,124.67 (3,911.68–4,956.16) | 5,464.06 (5,267.46–5,939.20) | 196 / 164 / 3 | 102.27% | 335.2 MiB (16.37%) | `docker-stats-rmq-sep-false-p64.log` |
| `sep=true, p64` | 10,684.9 (9,139.9–11,328.7) | 4,481.02 (4,157.44–5,021.70) | 6,201.34 (5,644.29–7,102.46) | 192 / 104 / 3 | 165.75% | 320.3 MiB (15.64%) | `docker-stats-rmq-sep-true-p64.log` |
| `sep=true, p256` | **21,106.5** (19,277.8–21,496.3) | 1,779.71 (1,726.46–1,812.48) | 2,117.63 (2,062.34–2,289.66) | 196 / 194 / 5 | 182.87% | 305.4 MiB (14.91%) | `docker-stats-rmq-sep-true-p256.log` |
| `sep=true, p512` | **21,316.0** (19,995.5–22,051.7) | 943.10 (932.86–1,014.78) | 1,570.82 (1,533.95–1,579.01) | 212 / 195 / 22 | 186.55% | 228.5 MiB (11.16%) | `docker-stats-rmq-sep-true-p512.log` |
| `sep=true, p1024` | **22,156.7** (21,477.9–25,039.8) | **197.89** (191.74–291.33) | **495.10** (437.76–533.50) | 215 / 189 / 24 | 194.66% | **185.1 MiB (9.04%)** | `docker-stats-rmq-sep-true-p1024.log` |

- **Kết luận thống kê Step 4A (không chồng lấn `Min–Max`):**
  - **Prefetch `64` → `256/512/1024` (`R11-01`):** Tách kết nối đơn thuần ở `prefetch = 64` (`sep=true` vs `sep=false`) có khoảng chồng lấn (`9,139.9–11,328.7` vs `9,948.2–11,902.9`) nên chưa cải thiện thông lượng khi `prefetch` vẫn giữ `64`. Khi nâng `prefetch` lên `256..1024`, thông lượng tăng **không chồng lấn** từ `10,684.9` (`9,139.9–11,328.7`) lên **`22,156.7 msg/s`** (`21,477.9–25,039.8` ở `p1024`, tức **+107% / ~2.07×**), đồng thời độ trễ `p50` giảm **không chồng lấn** từ **`4,481.02 ms`** (`4,157.44–5,021.70`) xuống **`197.89 ms`** (`191.74–291.33 ms`, **~22.6×**), `p99` giảm từ **`6,201.34 ms`** xuống **`495.10 ms`** và RAM đỉnh của container RabbitMQ giảm còn `185.1 MiB`. Giữa `p256`, `p512`, `p1024`, thông lượng `Min–Max` chồng lấn nhau (`19.3–21.5k` vs `20.0–22.1k` vs `21.5–25.0k`), nhưng độ trễ `p50` và `p99` của `p1024` **thấp hơn không chồng lấn** so với cả `p256` và `p512`. Kết quả này là cơ sở trực tiếp cho ruling **`R11-01`**: đặt prefetch mặc định mới cho quorum queue là `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` (tức `1024` ở `concurrency = 16`).
  - **Outbox Enqueue-Batch (`ADR-036`) vs Enqueue đơn (`report-p10.md`):** `outbox.postgresql.enqueue-batch` (`8,945.5 msg/s`, `7,944.0–9,249.5`) nhanh hơn **~3.4×** không chồng lấn so với single enqueue ở `report-p10.md` (`2,598.8`, `2,579.7–2,716.4`); `outbox.mongodb.enqueue-batch` (`22,713.7 msg/s`, `18,216.7–23,253.4`) nhanh hơn **~12.4×** không chồng lấn (`1,831.4`, `1,760.6–1,842.5`).
  - **Inbox SQL Server (`ADR-037`, tỉ lệ trùng 20%):** `InsertFirst` (`1,598.1`, `1,515.3–1,606.3 msg/s`) nhanh hơn **không chồng lấn** so với `CheckFirst` (`1,444.4`, `1,407.5–1,473.5 msg/s`) và nhanh hơn **không chồng lấn** so với `report-p10.md` (`1,218.0`, `1,198.7–1,270.3 msg/s`).
  - **Outbox Drain & Kafka E2E vs `report-p10.md` (`49211db`):** So với `report-p10.md`, với cấu hình ghim P-core `--affinity auto`, `kafka.e2e` (`44,413.0`, `44,064.0–44,522.7`), `outbox.sqlserver.rabbitmq` (`2,640.7`, `2,623.3–2,799.5`) và `outbox.mongodb.rabbitmq` (`3,001.6`, `2,542.0–3,126.8`) đều cao hơn **không chồng lấn**; riêng `outbox.postgresql.rabbitmq` (`2,412.3` vs `2,475.9`) và `outbox.sqlserver.kafka` (`2,236.9` vs `2,237.5`) **chồng lấn** (`->` không khác biệt có ý nghĩa).

---

## 6. Step 4B — `Aster.Benchmarks.Messaging` (5× cô lập, ghim P-core `0xFFF`, `12baef7`)

Chạy đủ `50/50` lượt độc lập (10 lớp × 5 process, `Seed = 20261203`, `0` lỗi, `0` drift warning). Nguồn: `artifacts/p11-step4/bench-messaging/summary.json` và `runs/run-0{1..5}-*/results/*-report-full.json`.

| Class | Method | Mean ± Error (99.9% CI) | Median | Min–Max Mean | Spread | Alloc (Min–Max) |
|---|---|---:|---:|---|---:|---:|
| `A1AsterInMemory` | `NoiseFloor` | **9.71 ± 0.24 ns** | 9.38 ns | 9.13 – 10.76 ns | 17.8% | 0 B |
| `A1AsterInMemory` | `PublishConsume_Single` | **28.26 ± 2.43 µs** | 29.42 µs | 14.30 – 39.34 µs | 175.0% | 1,583 B (1,569–1,624) |
| `A2AsterBatch` | `NoiseFloor` | **0.40 ± 0.03 ns** | 0.38 ns | 0.35 – 0.50 ns | 44.6% | 0 B |
| `A2AsterBatch` | `SinglePublish_100` | **2.55 ± 0.10 µs** | 2.42 µs | 2.43 – 2.74 µs | 12.6% | 1,140 B |
| `A2AsterBatch` | `PublishBatch_100` | **3.41 ± 0.10 µs** | 3.30 µs | 3.27 – 3.71 µs | 13.3% | 1,166 B |
| `A3AsterEnvelopeBuild` | `NoiseFloor` | **0.06 ± 0.03 ns** | 0.06 ns | 0.03 – 0.07 ns | 107.4% | 0 B |
| `A3AsterEnvelopeBuild` | `EnvelopeBuildOnly` | **373.53 ± 7.37 ns** | 375.33 ns | 365.84 – 384.37 ns | 5.1% | 672 B |
| `A3AsterEnvelopeBuild` | `EnvelopeBuildAndNoOpOutboxStore` | **378.14 ± 7.47 ns** | 377.03 ns | 375.53 – 399.34 ns | 6.3% | 672 B |
| `A4AsterSerializer` | `NoiseFloor` | **0.02 ± 0.02 ns** | 0.02 ns | 0.00 – 0.03 ns | — | 0 B |
| `A4AsterSerializer` | `Baseline_StjDirect` | **222.32 ± 4.25 ns** | 221.49 ns | 219.09 – 225.71 ns | 3.0% | 232 B |
| `A4AsterSerializer` | `Serialize_Small_SourceGen` | **222.93 ± 3.27 ns** | 224.01 ns | 222.23 – 231.84 ns | 4.3% | 232 B |
| `A4AsterSerializer` | `Serialize_Small_Reflection` | **379.73 ± 6.08 ns** | 379.83 ns | 370.17 – 387.45 ns | 4.7% | 544 B |
| `A4AsterSerializer` | `Serialize_Medium_SourceGen` | **1.88 ± 0.03 µs** | 1.88 µs | 1.86 – 1.92 µs | 3.1% | 1,976 B |
| `A4AsterSerializer` | `Serialize_Medium_Reflection` | **3.07 ± 0.06 µs** | 3.07 µs | 2.93 – 3.15 µs | 7.5% | 2,288 B |
| `A4AsterSerializer` | `Deserialize_Small_Reflection` | **853.20 ± 14.14 ns** | 854.22 ns | 834.13 – 870.53 ns | 4.4% | 1,168 B |
| `A4AsterSerializer` | `Deserialize_Small_SourceGen` | **884.82 ± 14.31 ns** | 882.77 ns | 867.74 – 908.56 ns | 4.7% | 1,168 B |
| `A4AsterSerializer` | `Deserialize_Medium_Reflection` | **8.44 ± 0.17 µs** | 8.43 µs | 8.07 – 8.53 µs | 5.6% | 8,832 B |
| `A4AsterSerializer` | `Deserialize_Medium_SourceGen` | **9.10 ± 0.18 µs** | 9.07 µs | 8.76 – 9.42 µs | 7.5% | 8,832 B |
| `B1AsterInProcess` | `NoiseFloor` | **12.21 ± 0.48 ns** | 12.50 ns | 11.10 – 13.63 ns | 22.8% | 0 B |
| `B1AsterInProcess` | `PublishConsume_Default_Serialized` | **27.72 ± 3.08 µs** | 29.25 µs | 26.03 – 37.20 µs | 42.9% | 1,632 B (1,617–1,632) |
| `B1AsterInProcess` | `PublishConsume_ForceSerialize` | **29.73 ± 3.64 µs** | 31.59 µs | 22.21 – 37.17 µs | 67.4% | 1,612 B (1,581–1,632) |
| `B1MassTransitInProcess` | `NoiseFloor` | **12.38 ± 0.49 ns** | 11.72 ns | 10.32 – 13.06 ns | 26.6% | 0 B |
| `B1MassTransitInProcess` | `PublishConsume_Default_Serialized` | **123.66 ± 5.91 µs** | 118.04 µs | 112.29 – 124.35 µs | 10.8% | 16,440 B |
| `B1MassTransitInProcess` | `PublishConsume_ForceSerialize` | **123.26 ± 7.07 µs** | 116.28 µs | 107.68 – 134.40 µs | 24.8% | 16,440 B |
| `B1WolverineInProcess` | `NoiseFloor` | **15.57 ± 1.55 ns** | 14.84 ns | 13.03 – 17.43 ns | 33.8% | 0 B |
| `B1WolverineInProcess` | `PublishConsume_Default_ClrPassThrough` *(0 JSON)* | **9.92 ± 0.75 µs** | 9.61 µs | 8.59 – 13.95 µs | 62.5% | 1,396 B (1,394–1,398) |
| `B2AsterMediatorWorkflow` | `NoiseFloor` | **11.50 ± 0.46 ns** | 11.72 ns | 10.92 – 12.56 ns | 15.0% | 0 B |
| `B2AsterMediatorWorkflow` | `Workflow_ThreeStep` *(2 JSON)* | **56.39 ± 2.27 µs** | 54.62 µs | 46.45 – 60.83 µs | 31.0% | 3,392 B |
| `B2MassTransitMediatorWorkflow` | `NoiseFloor` | **12.14 ± 0.87 ns** | 12.11 ns | 10.68 – 13.19 ns | 23.5% | 0 B |
| `B2MassTransitMediatorWorkflow` | `Workflow_ThreeStep` *(2 stack, 2 JSON)* | **230.72 ± 24.93 µs** | 234.60 µs | 223.82 – 254.06 µs | 13.5% | 45,392 B (45,208–45,392) |
| `B2WolverineMediatorWorkflow` | `NoiseFloor` | **15.49 ± 1.32 ns** | 14.84 ns | 12.62 – 17.15 ns | 35.9% | 0 B |
| `B2WolverineMediatorWorkflow` | `Workflow_ThreeStep` *(0 JSON)* | **46.08 ± 2.03 µs** | 45.45 µs | 44.04 – 47.61 µs | 8.1% | 3,452 B (3,450–3,452) |

- **Kết luận Step 4B (không chồng lấn):**
  - **ASTER vs MassTransit `8.5.12`:** ASTER nhanh hơn **không chồng lấn** (~`4.46×` ở `B1`, ~`4.09×` ở `B2`) và cấp phát ít hơn **~10.1×–13.4×** (`1,632 B` vs `16,440 B` ở `B1`; `3,392 B` vs `45,392 B` ở `B2`).
  - **ASTER vs Wolverine `6.67.0`:** Ở `B1`, Wolverine nhanh hơn không chồng lấn (`8.59–13.95 µs` vs `26.03–37.20 µs`) vì `LocalQueue` truyền thẳng CLR (`0` vòng JSON). Ở `B2`, dù `Mean ± Error` của lượt median tách biệt (`56.39 ± 2.27` vs `46.08 ± 2.03 µs`), khoảng `Min–Max` qua 5 process **chồng lấn sát ngưỡng** (`46.45–60.83 µs` vs `44.04–47.61 µs`) `->` **không khẳng định nhanh hơn** theo quy tắc `Min–Max` (`ADR-030`). Cấp phát ở `B2` gần tương đương (`3,392 B` vs `3,452 B`).
  - **A4 Serializer:** `Serialize_Small_SourceGen` (`222.93 ± 3.27 ns`, `232 B`) **chồng lấn hoàn toàn** với `Baseline_StjDirect` (`222.32 ± 4.25 ns`, `232 B`) — đạt ngang trực tiếp `System.Text.Json`.

---

## 7. Step 5.1 — Sửa `outbox.sqlserver.enqueue-batch` (`dcb477f`, 3/3 PASS)

Ở Step 4A (`12baef7`), `outbox.sqlserver.enqueue-batch` lỗi ở 16 producer đồng thời (`DbUpdateException` / `InvalidOperationException` thiếu `EnableRetryOnFailure()`). Sau khi bổ sung `sql => sql.EnableRetryOnFailure()` trong `tests/Load/Aster.LoadHarness/Scenarios/SqlServer/SqlServerOutboxEnqueueBatchScenario.cs` (commit `31e101c`, kiểm chứng tại `dcb477f`), kết quả 3 lần lặp (`artifacts/p11-step5/load/outbox-sqlserver-enqueue-batch/outbox.sqlserver.enqueue-batch.jsonl`):

| Kịch bản | Đạt | Msg/s Median (Min–Max) | p50 (Min–Max, ms) | p90 (ms) | p99 (Min–Max, ms) | Max (ms) | Alloc | GC (Gen0/1/2) | Thiếu / Trùng |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `outbox.sqlserver.enqueue-batch` (`dcb477f`) | **3/3** | **4,847.5** (4,843.4–5,113.1) | **320.00** (300.54–321.02) | 446.98 | **592.90** (543.74–607.23) | 722.09 | 37,511 B/msg | 1178 / 744 / 247 | 0 / 0 |
| *Đối chiếu single enqueue (`report-p10.md`)* | 3/3 | *1,401.8 (949.4–1,468.6)* | *10.03* | — | *24.48* | — | — | — | *0 / 0* |

- **Kết luận:** Đạt **3/3 PASS** (`0` mất / `0` trùng), thông lượng batch enqueue SQL Server đạt **~3.46×** không chồng lấn so với single enqueue (`4,843.4–5,113.1` vs `949.4–1,468.6 msg/s`).

---

## 8. Step 5.2 — Wave 2: A4 Newtonsoft & So sánh RabbitMQ thật C1/C2 (`ccaef79`)

### 8.1. Part 1 — A4 Serializer (`STJ SourceGen` vs `STJ Reflection` vs `Newtonsoft.Json`, 5×)

Nguồn: `artifacts/p11-step5/bench-a4/summary.json` (`5/5` valid, `0` warnings).

| Method | Mean ± Error (99.9% CI) | Median | Min–Max Mean | Spread | Alloc |
|---|---:|---:|---|---:|---:|
| `NoiseFloor` | **0.01 ± 0.02 ns** | 0.00 ns | 0.01 – 0.03 ns | — | 0 B |
| `Baseline_StjDirect` | **220.28 ± 4.28 ns** | 218.90 ns | 216.65 – 226.35 ns | 4.5% | 232 B |
| `Serialize_Small_SourceGen` | **227.11 ± 4.40 ns** | 225.93 ns | 220.46 – 235.59 ns | 6.9% | 232 B |
| `Serialize_Small_Reflection` | **376.37 ± 7.20 ns** | 374.93 ns | 370.94 – 378.92 ns | 2.2% | 544 B |
| `Serialize_Small_Newtonsoft` | **799.54 ± 14.80 ns** | 798.99 ns | 791.39 – 816.48 ns | 3.2% | 3,416 B |
| `Deserialize_Small_Reflection` | **837.15 ± 15.52 ns** | 838.62 ns | 820.72 – 842.82 ns | 2.7% | 1,168 B |
| `Deserialize_Small_SourceGen` | **885.59 ± 17.08 ns** | 877.51 ns | 871.16 – 906.58 ns | 4.1% | 1,168 B |
| `Deserialize_Small_Newtonsoft` | **1,552.97 ± 25.02 ns** | 1,555.40 ns | 1,540.84 – 1,581.52 ns | 2.6% | 7,424 B |
| `Serialize_Medium_SourceGen` | **1.87 ± 0.04 µs** *(1,867.78 ns)* | 1.86 µs | 1.84 – 1.91 µs | 3.9% | 1,976 B |
| `Serialize_Medium_Reflection` | **2.93 ± 0.05 µs** *(2,926.95 ns)* | 2.93 µs | 2.87 – 3.06 µs | 6.8% | 2,288 B |
| `Serialize_Medium_Newtonsoft` | **6.46 ± 0.12 µs** *(6,463.76 ns)* | 6.46 µs | 6.45 – 6.72 µs | 4.3% | 12,088 B |
| `Deserialize_Medium_Reflection` | **8.21 ± 0.16 µs** *(8,208.56 ns)* | 8.26 µs | 7.70 – 8.38 µs | 8.8% | 8,832 B |
| `Deserialize_Medium_SourceGen` | **9.04 ± 0.17 µs** *(9,035.19 ns)* | 8.98 µs | 8.80 – 9.56 µs | 8.7% | 8,832 B |
| `Deserialize_Medium_Newtonsoft` | **12.52 ± 0.25 µs** *(12,523.75 ns)* | 12.53 µs | 12.23 – 12.88 µs | 5.2% | 22,776 B |

- **Kết luận A4 (không chồng lấn):**
  - `Serialize_Small_SourceGen` (`220.46–235.59 ns`) **chồng lấn** với `Baseline_StjDirect` (`216.65–226.35 ns`) và nhanh hơn **không chồng lấn** ~`1.66×` vs `Reflection` (`370.94–378.92 ns`) và ~`3.52×` vs `Newtonsoft` (`791.39–816.48 ns`, giảm `14.7×` alloc: `232 B` vs `3,416 B`).
  - `Serialize_Medium_SourceGen` (`1.84–1.91 µs`, `1,976 B`) nhanh hơn **không chồng lấn** ~`1.57×` vs `Reflection` (`2.87–3.06 µs`) và ~`3.46×` vs `Newtonsoft` (`6.45–6.72 µs`, `12,088 B`).
  - Ở chiều **Deserialize**, `STJ` (`Reflection` & `SourceGen`) đều nhanh hơn **không chồng lấn** so với `Newtonsoft` (`820–907 ns / 1,168 B` vs `1,541–1,582 ns / 7,424 B` ở Small; `7.70–9.56 µs / 8,832 B` vs `12.23–12.88 µs / 22,776 B` ở Medium).

### 8.2. Part 2 — C1 & C2 So sánh trên RabbitMQ thật (`30/30` runs, `Seed = 20261203`)

Tham số đồng nhất cho cả 3 thư viện (`ADR-030` Wave 2): `--messages 100000 --warmup 5000 --payload-bytes 512 --producers 16 --consumer-concurrency 16 --prefetch 64 --publish-mode single --repeat 1` (5 lượt xáo trộn ngẫu nhiên cho mỗi kịch bản). Container: `rabbitmq:4.1-management` (`2 CPU / 2 GiB`). Nguồn: `artifacts/p11-step5/load/compare-wave2/`.

| Kịch bản | Đạt | Thiếu / Trùng | Msg/s Median (Min–Max) | p50 ms Median (Min–Max) | p90 ms | p99 ms Median (Min–Max) | Alloc B/msg (Min–Max) | CPU% (Min–Max) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `compare.rabbitmq.e2e.aster` | 5/5 | 0 / 0 | **3,860.5** (3,742.4–4,164.5) | **3.67** (3.52–3.81) | 5.53 | **10.64** (9.33–11.38) | **7,235** (7,226–7,244) | 1.8% (1.6–2.2) |
| `compare.rabbitmq.e2e.masstransit` | 5/5 | 0 / 0 | **3,674.6** (3,521.0–3,858.9) | **4.03** (3.95–4.08) | 5.85 | **9.78** (8.94–11.12) | **27,893** (27,868–27,931) | 3.2% (2.8–3.3) |
| `compare.rabbitmq.e2e.wolverine` | 5/5 | 0 / 0 | **4,042.0** (3,902.2–4,177.0) | **3.76** (3.71–3.76) | 5.00 | **8.24** (7.93–9.90) | **9,704** (9,665–9,720) | 2.4% (2.4–3.1) |
| `compare.rabbitmq.mediator.aster` | 5/5 | 0 / 0 | **2,031.0** (1,989.0–2,063.4) | **1,624.06** (1,505.28–1,804.29) | 3,108.86 | **3,362.82** (2,912.26–3,428.35) | **17,048** (17,033–17,055) | 2.0% (1.9–2.1) |
| `compare.rabbitmq.mediator.masstransit` | 5/5 | 0 / 0 | **2,843.1** (2,825.1–2,900.9) | **2,158.59** (2,117.63–2,224.13) | 4,059.14 | **4,132.86** (4,026.37–4,464.64) | **69,921** (69,861–69,955) | 6.0% (5.9–6.0) |
| `compare.rabbitmq.mediator.wolverine` | 5/5 | 0 / **240** | **2,680.4** (2,608.4–3,323.4) | **5,660.67** (144.13–6,004.74) | 9,977.86 | **10,076.16** (326.14–10,272.77) | **22,711** (22,582–22,739) | 3.1% (2.9–3.6) |

- **Kiểm tra Parity & Giao nhận (`schedule-and-run.log`):**
  - Cả 3 thư viện đều dùng `delivery_mode = 2` (durable), `serializedBodyBytes = 512` (MassTransit gói envelope `application/vnd.masstransit+json` nên `wirePayloadBytes = 1,546–1,573`, ASTER & Wolverine `512–513`).
  - `compare.rabbitmq.mediator.wolverine` ghi nhận `240` bản trùng lặp ở 4/5 lượt (`Run 1: 64`, `Run 2: 48`, `Run 3: 64`, `Run 4: 0`, `Run 5: 64`; `missingMessages = 0` nên vẫn `PASSED` theo ngữ nghĩa at-least-once). ASTER và MassTransit có `0` trùng lặp ở cả `30/30` lượt.
- **Kết luận thống kê C1 & C2 (áp nghiêm `Min–Max` không chồng lấn):**
  - **C1 (`rabbitmq.e2e`, single publish):** Khoảng thông lượng `Min–Max` của cả 3 thư viện **chồng lấn nhau** (`3,742.4–4,164.5` vs `3,521.0–3,858.9` vs `3,902.2–4,177.0` msg/s) `->` **không khẳng định bên nào nhanh hơn về thông lượng ở cấu hình single/prefetch=64**. Về độ trễ `p50`, ASTER (`3.52–3.81 ms`) thấp hơn **không chồng lấn** so với MassTransit (`3.95–4.08 ms`) và chồng lấn với Wolverine (`3.71–3.76 ms`). Về **cấp phát bộ nhớ**, ASTER (`7,226–7,244 B/msg`) thấp hơn **không chồng lấn** **~3.85×** so với MassTransit (`27,868–27,931 B/msg`) và **~25%** so với Wolverine (`9,665–9,720 B/msg`), với `Client CPU%` thấp nhất (`1.6–2.2%`).
  - **C2 (`rabbitmq.mediator`, 2 chặng OrderPlaced → StockReserved):** Về thông lượng, MassTransit (`2,825.1–2,900.9`) và Wolverine (`2,608.4–3,323.4`) cao hơn **không chồng lấn** so với ASTER (`1,989.0–2,063.4 msg/s`) ở cấu hình `single` / `prefetch = 64` và mặc định `PublisherChannelCount = 16` (xem §8.3 để biết nút cổ chai slot 1-in-flight trên C2 và tác dụng khi nâng lên `32`/`64`). Ngược lại, về **độ trễ** (`p50` và `p99`), ASTER (`p50 1,505.28–1,804.29 ms`, `p99 2,912.26–3,428.35 ms`) thấp hơn **không chồng lấn** so với MassTransit (`p50 2,117.63–2,224.13 ms`, `p99 4,026.37–4,464.64 ms`) và chồng lấn với Wolverine (khoảng rất rộng `144.13–6,004.74 ms` do 1 lượt nhanh và 4 lượt `4.4–6.0 s`). Về **cấp phát**, ASTER (`17,033–17,055 B/msg`) thấp hơn **không chồng lấn** **~4.10×** so với MassTransit (`69,861–69,955 B/msg`) và **~25%** so với Wolverine (`22,582–22,739 B/msg`).

#### Bảng đối chiếu ngữ nghĩa & công bằng giữa 3 driver (`RabbitMQ.Client` `7.3.0`)

| Tiêu chí so sánh | ASTER (`Aster.Messaging.Transport.RabbitMQ`) | MassTransit (`MassTransit.RabbitMqTransport 8.5.12`) | Wolverine (`WolverineFx.RabbitMQ 6.67.0`) |
|---|---|---|---|
| **Bật & chờ Publisher Confirms từng message (C1 & C2 `Exchange2`)** | **CÓ.** `PublisherConfirms = true` (`AsterComparisonDrivers.cs:152, 273`); `CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true)` (`RabbitMqTransport.cs:2880-2882`); `PublishCore` (`:1781-1787`) và chặng `Exchange2` (`AsterComparisonDrivers.cs:65-74`) đều `await channel.BasicPublishAsync(...)` | **CÓ.** `h.PublisherConfirmation = true` (`MassTransitComparisonDrivers.cs:148, 248`); `CreateChannelOptions(true, true, ...)` + `AwaitAck = true` trên cả publish ngoài lẫn chặng `Exchange2` (`MassTransitComparisonDrivers.cs:64-72`) | **CÓ.** `PublisherConfirmationsEnabled = true; PublisherConfirmationTrackingEnabled = true` (`WolverineComparisonDrivers.cs:198-199, 309-310`) + `.SendInline()` (`:223, 343, 357`) buộc `InlineSendingAgent` -> `RabbitMqSender` `await channel.BasicPublishAsync(...)` ở cả chặng ngoài và `Exchange2` (`:63-69`) |
| **Pipelining trong 1 kênh vs 1-in-flight / slot** | **1-in-flight / slot × `PublisherChannelCount` (`16` mặc định):** `SelectIdleFirstSlot` + `SemaphoreSlim Gate(1, 1)` (`RabbitMqTransport.cs:85, 1749, 2706-2724, 2862`) tuần tự hóa từng kênh publisher (tối đa `16` confirm đồng thời với mặc định `16`) | **Pipeline trên 1 kênh dùng chung:** `SharedChannelContext` không có semaphore ngoài; `RabbitMQ.Client` 7.x `BasicPublishCoreAsync` giải phóng `_confirmSemaphore` ngay sau khi ghi frame và `await` confirm `TaskCompletionSource` song song | **Pipeline trên 1 kênh / `RabbitMqSender`:** `1` `IChannel` cho `Exchange1` và `1` `IChannel` cho `Exchange2`, không có semaphore ngoài — cả `16` caller cùng pipeline confirm trên kênh đó qua `RabbitMQ.Client` 7.x |
| **Số kết nối AMQP** | **2** (`-publish` + `-consume` khi `SeparateConsumerConnection = true`, `RabbitMqTransport.cs:90`) | **1** (`ConnectionContextSupervisor` dùng chung cho bus) | **2** (`_listenerConnection` + `_sendingConnection` trong `RabbitMqTransport`) |
| **Thời điểm & cơ chế Consumer ACK** | **Sau handler, gom batch tích lũy:** `RabbitMqTransportConsumer` (`:746-762`) gọi `ChannelAckBatcher.RecordAck` (`ChannelAckBatcher.cs:65-94` constructor, `:148-210` `RecordAck`, `:827` `BasicAckAsync(multiple: true)`, `batchSize = 32`, `5 ms`) sau khi handler hoàn tất | **Sau handler, ACK từng message:** `RabbitMqReceiveLockContext.Complete()` gọi `BasicAckAsync(tag, multiple: false)` sau khi `Consume` hoàn tất | **Trước handler (Early-ACK khi vào RAM buffer), ACK đơn:** `.BufferedInMemory()` (`WolverineComparisonDrivers.cs:206, 317, 326`) đưa envelope vào `BufferedReceiver._receivingBlock` (`10,000` slot) rồi đẩy ngay `_completeBlock` (`BasicAckAsync(multiple: false)`) **trước** khi handler chạy |
| **Retry / DLQ / Telemetry parity** | `MaxAttempts = 1`, không redelivery, `Telemetry.Enabled = false` (`AsterComparisonDrivers.cs:146-148, 267-269`), `delivery_mode = 2` | `UseMessageRetry(r => r.None())`, `DiscardSkippedMessages()` (`MassTransitComparisonDrivers.cs:163-164, 271-272`), `delivery_mode = 2` | `DisableAllWolverineMessagePersistence()`, `DisableDeadLetterQueueing()`, `Policies.OnAnyException().Discard()`, `TelemetryEnabled(false)` (`WolverineComparisonDrivers.cs:184, 194, 226, 360`), `delivery_mode = 2` |

#### Nguyên nhân gốc `240` bản trùng lặp & gai độ trễ `4.4–6.0 s` của Wolverine trong `compare.rabbitmq.mediator.wolverine`

1. **Chuỗi cấu hình gây mất cân bằng prefetch ↔ handler:** `WolverineComparisonDrivers.cs:314-321` cấu hình `Queue1` với `.BufferedInMemory()`, `PreFetchCount(64)`, `ConsumerDispatchConcurrency(16)`, `MaximumParallelMessages(16)`, và **không gọi `.DrainWaitForPrefetch()`** (mặc định `RabbitMqQueue.DrainWaitForPrefetch = false`).
2. **Early-ACK làm đầy `BufferedReceiver` vượt ngưỡng `BufferingLimits(1000, 500)`:** Trong C1, handler nhẹ hoàn tất tức thì nên hàng đợi nội bộ không đầy (`0/5` trùng lặp, `p50 = 3.71–3.76 ms`). Trong C2, handler trên `Queue1` phải thực hiện `bus.InvokeAsync` + `await bus.PublishAsync(ComparisonStockReserved)` chờ confirm trên `Exchange2`; do `.BufferedInMemory()` đã `BasicAckAsync` ngay khi nhận vào RAM, RabbitMQ tiếp tục bơm tối đa tốc độ khiến `BufferedReceiver.QueueCount` vượt ngưỡng mặc định **`BufferingLimits(Maximum: 1000, Restart: 500)`** của `Endpoint`.
3. **Chu kỳ `BackPressureSweeper` 2 giây tạo răng cưa `4.4–6.0 s` `p50`:** Khi `BackPressureSweeper` (chu kỳ **2 giây**) phát hiện `QueueCount > 1000`, `BackPressureAgent` gọi `ListeningAgent.MarkAsTooBusyAndStopReceivingAsync()` để `StopAsync()` + `DisposeAsync()` `RabbitMqListener` (trong khi giữ nguyên `BufferedReceiver` sống), và chỉ khởi động lại listener mới khi một nhịp quét 2 giây sau thấy `QueueCount <= 500`. Điều này tạo ra các đợt đóng/mở kéo dài nhiều giây ở 4/5 lượt (`p50 = 4.40–6.00 s`, `p99 = 8.99–10.27 s`, `max = 9.02–10.30 s`), ngoại trừ `Run 4` nơi `QueueCount` chưa chạm `1000` tại các mốc quét 2 giây (`0` trùng lặp, `p50 = 144.13 ms`).
4. **Đóng kênh đột ngột khi `DrainWaitForPrefetch == false` tạo đúng `<= 64` bản trùng mỗi lượt:** Vì `DrainWaitForPrefetch = false`, `RabbitMqListener.StopAsync()` gửi `BasicCancelAsync(tag, noWait: true)` và **bỏ qua hoàn toàn** `WaitForCancelOksAsync` lẫn `DrainBatchedDeliveriesAsync()`, sau đó `DisposeAsync()` gọi `BatchingChannel.TriggerBatch()` (`5 ms` / `100` item) một cách **bất đồng bộ không await** rồi gọi thẳng `IChannel.CloseAsync()`. Tối đa `PreFetchCount = 64` delivery đã giao cho consumer (`16` luồng dispatch của `AsyncConsumerDispatcher`, gom thành bội số của `16`: `48` và `64`) tiếp tục chạy qua `BufferedReceiver` để phát sinh Step 1/2/3, trong khi `BasicAckAsync` muộn thất bại trên kênh đã đóng (`AlreadyClosedException`) khiến RabbitMQ **requeue & phát lại** khi listener mở lại:
   - `Run 4` (`[3/30]`): **`0`** trùng (`p50 = 144.13 ms`); `Run 1` (`[6/30]`): **`64`** (`p50 = 5,660.67 ms`); `Run 5` (`[16/30]`): **`64`** (`p50 = 6,004.74 ms`); `Run 2` (`[26/30]`): **`48`** (`p50 = 4,399.10 ms`); `Run 3` (`[28/30]`): **`64`** (`p50 = 5,922.82 ms`) — tổng **`240` trùng**, **`0` thiếu** (`compare.rabbitmq.mediator.wolverine.jsonl`, `schedule-and-run.log`).
- *(Ghi chú về `connections=2 channels=3` trong `schedule-and-run.log` tại `Run 4`, `Run 1`, `Run 3` — dòng `189, 258, 764`: `ComparisonRabbitMqTopology.ProbeBrokerStateAsync` (`ComparisonRabbitMqTopology.cs:176-192`) đọc `/api/connections` và `/api/channels` của RabbitMQ Management Plugin, vốn chỉ cập nhật mỗi **5 giây** (`collect_statistics_interval`). Các lượt C1 và ASTER/MassTransit kết thúc warmup trước tick 5 giây nên báo `0/0`; khi warmup 2 chặng + `TypeLoadMode.Dynamic` của Wolverine C2 vượt qua mốc 5 giây, probe ghi nhận đủ 2 kết nối `_listenerConnection`/`_sendingConnection` và 3 kênh đang mở tại thời điểm thống kê — 2 listener + 1 lazy `RabbitMqSender`, hoặc một kênh `Queue1` vừa bị `BackPressureAgent` đóng/mở lại).*

### 8.3. Quét `PublisherChannelCount` (`16/32/64`) × `Prefetch` (`64/1024`) trên C1 & C2 (`60/60` PASS, `Seed = 20261204`)

Để kiểm chứng giả thuyết C2 của ASTER bị nghẽn tại trần mặc định `PublisherChannelCount = 16` (1-in-flight/slot đối mặt với `16` producer + `16` consumer bước 1 = `32` caller publish đồng thời), đội ngũ chạy ma trận `12` cấu hình × `5` lần lặp ngẫu nhiên = **`60/60` lượt PASS** (`0` mất / `0` trùng trên mọi lượt; `--messages 100000 --warmup 5000 --payload-bytes 512 --producers 16 --consumer-concurrency 16 --publish-mode single --repeat 1 --affinity auto`, commit `0fd985a`, `2026-12-03T21:07Z–21:55Z`). Nguồn: `artifacts/p11-step5/load/compare-wave2-pubchan/`.

| Kịch bản | Cấu hình | Prefetch | PubCh | Msg/s Median [Min–Max] | p50 ms Median [Min–Max] | p90 ms Median [Min–Max] | p99 ms Median [Min–Max] | Max ms Median [Min–Max] | Alloc B/msg [Min–Max] | CPU% [Min–Max] | Thiếu / Trùng | Nguồn JSONL (`compare-wave2-pubchan/...`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **C1** (`e2e.aster`) | `c1-p64-ch16` | 64 | 16 | **3,799.1** [3,316.3–3,987.0] | **3.85** [3.66–4.20] | 5.64 [5.22–7.48] | 10.10 [9.65–12.18] | 34.87 [30.09–55.06] | 7,268 [7,183–7,273] | 1.8% [1.7–2.1] | 0 / 0 | `c1-p64-ch16/c1-p64-ch16.jsonl` |
| **C1** (`e2e.aster`) | `c1-p64-ch32` | 64 | 32 | **4,055.9** [3,902.4–4,281.9] | **3.70** [3.64–3.99] | 4.89 [4.25–5.22] | 7.70 [7.64–9.71] | 23.60 [19.73–28.77] | 7,259 [7,207–7,323] | 1.9% [1.7–2.6] | 0 / 0 | `c1-p64-ch32/c1-p64-ch32.jsonl` |
| **C1** (`e2e.aster`) | `c1-p64-ch64` | 64 | 64 | **3,498.9** [1,470.9–3,867.7] | **4.18** [3.93–10.54] | 6.10 [5.18–15.31] | 10.86 [7.59–19.74] | 28.98 [21.43–36.93] | 7,187 [7,153–7,259] | 2.0% [0.8–2.1] | 0 / 0 | `c1-p64-ch64/c1-p64-ch64.jsonl` |
| **C1** (`e2e.aster`) | `c1-p1024-ch16` | 1024 | 16 | **3,478.1** [2,198.8–4,007.5] | **4.08** [3.64–5.11] | 7.08 [5.26–11.70] | 11.86 [9.84–23.01] | 33.52 [32.16–65.28] | 7,255 [7,186–7,327] | 2.0% [1.2–2.3] | 0 / 0 | `c1-p1024-ch16/c1-p1024-ch16.jsonl` |
| **C1** (`e2e.aster`) | `c1-p1024-ch32` | 1024 | 32 | **3,671.5** [1,568.3–4,126.9] | **4.08** [3.64–9.90] | 5.19 [4.50–12.50] | 8.56 [7.35–20.32] | 28.37 [21.94–32.04] | 7,212 [7,170–7,263] | 2.2% [0.8–2.2] | 0 / 0 | `c1-p1024-ch32/c1-p1024-ch32.jsonl` |
| **C1** (`e2e.aster`) | `c1-p1024-ch64` | 1024 | 64 | **4,044.6** [3,250.8–4,075.8] | **3.88** [3.78–4.52] | 4.74 [4.49–6.65] | 7.64 [6.71–9.62] | 23.30 [20.13–30.51] | 7,245 [7,120–7,251] | 2.1% [1.7–2.3] | 0 / 0 | `c1-p1024-ch64/c1-p1024-ch64.jsonl` |
| **C2** (`mediator.aster`) | `c2-p64-ch16` | 64 | 16 | **1,996.7** [1,291.3–2,044.7] | **1,759.23** [1,599.49–1,976.32] | 2,969.60 [2,691.07–4,182.02] | 3,272.70 [2,928.64–6,692.86] | 3,306.91 [2,950.36–6,817.07] | 17,078 [16,988–17,099] | 1.9% [1.4–2.3] | 0 / 0 | `c2-p64-ch16/c2-p64-ch16.jsonl` |
| **C2** (`mediator.aster`) | `c2-p64-ch32` | 64 | 32 | **3,417.6** [3,222.2–3,448.0] | **232.70** [171.78–440.83] | 441.86 [317.95–619.52] | 511.49 [365.06–685.06] | 529.50 [404.96–705.45] | 16,178 [16,105–16,188] | 3.3% [3.0–3.5] | 0 / 0 | `c2-p64-ch32/c2-p64-ch32.jsonl` |
| **C2** (`mediator.aster`) | `c2-p64-ch64` | 64 | 64 | **3,459.7** [1,452.9–3,679.4] | **71.55** [58.30–83.07] | 118.14 [105.60–171.78] | 134.91 [115.58–180.99] | 152.53 [126.93–186.93] | 16,075 [16,022–16,127] | 2.8% [1.2–3.2] | 0 / 0 | `c2-p64-ch64/c2-p64-ch64.jsonl` |
| **C2** (`mediator.aster`) | `c2-p1024-ch16` | 1024 | 16 | **2,018.0** [782.3–2,087.0] | **1,513.47** [1,386.50–2,387.97] | 2,748.42 [2,691.07–4,333.57] | 3,026.94 [2,904.06–5,005.31] | 3,048.99 [2,935.98–5,076.88] | 17,103 [17,042–17,188] | 1.9% [1.0–2.1] | 0 / 0 | `c2-p1024-ch16/c2-p1024-ch16.jsonl` |
| **C2** (`mediator.aster`) | `c2-p1024-ch32` | 1024 | 32 | **3,440.6** [3,058.1–3,492.7] | **120.70** [110.46–226.05] | 201.98 [172.29–340.48] | 242.94 [182.53–370.18] | 290.47 [218.87–390.50] | 16,189 [16,130–16,205] | 3.0% [2.4–3.3] | 0 / 0 | `c2-p1024-ch32/c2-p1024-ch32.jsonl` |
| **C2** (`mediator.aster`) | `c2-p1024-ch64` | 1024 | 64 | **3,407.6** [1,469.5–3,571.4] | **76.16** [53.31–103.81] | 107.90 [70.27–133.38] | 116.86 [85.12–144.64] | 123.78 [105.47–206.44] | 16,118 [16,066–16,137] | 2.9% [1.3–3.3] | 0 / 0 | `c2-p1024-ch64/c2-p1024-ch64.jsonl` |

- *(Lưu ý cửa sổ trễ tạm thời trên host `21:11Z–21:22Z`: Các lượt `[6/60]`–`[13/60]` trong `schedule-and-run.log` chịu suy giảm tốc độ host/WSL2 tạm thời ~50% trên tất cả cấu hình rơi vào khung giờ đó — gồm `c2-p1024-ch16/run-04 = 782.3`, `c2-p1024-ch64/run-02 = 1,529.7`, `c1-p1024-ch32/run-03 = 1,568.3`, `c2-p1024-ch64/run-04 = 1,469.5`, `c1-p64-ch64/run-02 = 1,470.9`, `c2-p64-ch64/run-04 = 1,452.9`, `c1-p64-ch64/run-01 = 2,307.6`, `c2-p64-ch16/run-01 = 1,291.3 msg/s`. Ngay cả trong các lượt chậm đó, `c2-p*-ch64` vẫn giữ `p50 = 53.31–62.53 ms` so với `1,599.49–2,387.97 ms` ở `ch16`.)*
- **Kết luận thống kê không chồng lấn & cơ sở Ruling `R11-03`:**
  1. **C1 (`16` publisher đồng thời) đã bão hòa ở `ch16`–`ch32`:** Thông lượng `ch16` / `ch32` / `ch64` chồng lấn nhau ở cả `p64` (`3,799.1` vs `4,055.9` vs `3,498.9`) và `p1024` (`3,478.1` vs `3,671.5` vs `4,044.6`), `p50` ổn định `3.70–4.18 ms`. Nâng lên `ch32` giảm không chồng lấn độ trễ `Max` (`34.87 -> 23.60 ms` ở `p64`, `33.52 -> 28.37 ms` ở `p1024`).
  2. **C2 (`32` caller publish đồng thời) mở khóa +71% thông lượng và giảm ~90% độ trễ khi nâng `16 -> 32` (7/7 chỉ số không chồng lấn):**
     - `prefetch = 64`: `Msg/s` tăng **+71.2%** (`1,996.7 [1,291.3–2,044.7]` -> `3,417.6 [3,222.2–3,448.0]`), `p50` giảm **-86.8%** (`1,759.23` -> `232.70 ms`), `p90` **-85.1%**, `p99` **-84.4%** (`3,272.70` -> `511.49 ms`), `Max` **-84.0%**, `Alloc` **-5.3%** (`17,078` -> `16,178 B/msg`), `Client CPU%` **+71.1%** (`1.9%` -> `3.3%`).
     - `prefetch = 1024`: `Msg/s` tăng **+70.5%** (`2,018.0 [782.3–2,087.0]` -> `3,440.6 [3,058.1–3,492.7]`), `p50` giảm **-92.0%** (`1,513.47` -> `120.70 ms`), `p90` **-92.7%**, `p99` **-92.0%** (`3,026.94` -> `242.94 ms`), `Max` **-90.5%**, `Alloc` **-5.3%**, `Client CPU%` **+58.5%**.
  3. **Nâng tiếp `32 -> 64` ở C2 không tăng thêm thông lượng (`3,417.6 -> 3,459.7` ở `p64`; `3,440.6 -> 3,407.6` ở `p1024`, chồng lấn) nhưng tiếp tục cắt mạnh độ trễ (4/4 chỉ số latency không chồng lấn):** `p50` giảm thêm **-69.3%** (`232.70 -> 71.55 ms` ở `p64`) / **-36.9%** (`120.70 -> 76.16 ms` ở `p1024`); `p99` giảm **-73.6%** (`511.49 -> 134.91 ms`) / **-51.9%** (`242.94 -> 116.86 ms`), do kênh dự phòng triệt tiêu tranh chấp slot giữa burst producer và bước publish lại trên consumer. *(Giữa `ch16` và `ch64`, `5/7` chỉ số không chồng lấn, riêng `Msg/s` & `CPU%` chồng lấn do 1–2 lượt rơi vào cửa sổ chậm `21:11Z–21:22Z`.)*
  4. **Quyết định `R11-03`:** Giữ nguyên mặc định `PublisherChannelCount = Math.Clamp(Environment.ProcessorCount, 1, 16)` (tránh nhân 2×–4× số kênh AMQP mỗi instance trên broker sau khi `rc.3` đã tách 2 kết nối `SeparateConsumerConnection`), đồng thời mở trần `MaxPublisherChannelCount` từ `16` lên **`128`** (`1..128`) để các hệ thống multi-hop hoặc publish đơn đồng thời cao chủ động đặt `32` hoặc `64`. Cơ chế pipelining trên 1 kênh (`BasicPublishAsync`) được hoãn sang `1.0.0-rc.4` kèm 5 cổng kiểm định an toàn bắt buộc.

---

## 9. Step 5.3 — Tối ưu vi mô & Cold Start (`ccaef79` → `15b7951`)

Tối ưu trong `15b7951`: tinh gọn đường dispatch `Aster.Mediator` (loại bỏ `2` behavior delegate allocation `-8 B`, tối ưu cache lookup), cache/lazy fingerprint & registrar ở `Aster.Mapping` (`GeneratedMapEntry` / `MappingFingerprint`), và tinh chỉnh `BatchPublishing` / `InMemoryTransport`.

### 9.1. Cold Start (`20` process tuần tự mỗi case)

Nguồn: `artifacts/p11-step5/micro-before/coldstart-before.md` vs `artifacts/p11-step5/micro-after/coldstart-after.md`.

| Nhóm | Case | Before `FirstResult` Median (Min / P90, ms) | After `FirstResult` Median (Min / P90, ms) | Before → After Alloc (B) | Đánh giá (so với drift đối chứng `+10.4%..+32.2%`) |
|---|---|---:|---:|---:|---|
| **Mapping** | `mapping.aster-generated` | **26.678** (25.981 / 27.596) | **16.905** (14.650 / 19.408) | **54,672 → 32,448** (`-40.6%`) | **NHANH HƠN KHÔNG CHỒNG LẤN** (`P90_after 19.408 < Min_before 25.981 ms`, `-36.6%`) dù máy trôi chậm `+10.4%..+32.2%` |
| **Mapping** | `mapping.aster-runtime` | 49.997 (47.195 / 52.128) | 57.328 (52.890 / 60.335) | 122,968 → 122,952 | Trôi chậm theo máy (`+14.7%`); không cải thiện |
| *Đối chứng* | `mapping.handwritten` | *7.423 (7.117 / 8.114)* | *8.198 (7.306 / 9.165)* | *600 → 600* | *Đối chứng chậm hơn +10.4%* |
| *Đối chứng* | `mapping.mapperly` | *7.553 (6.934 / 8.074)* | *9.498 (7.914 / 10.785)* | *624 → 624* | *Đối chứng chậm hơn +25.8%* |
| *Đối chứng* | `mapping.automapper` | *70.947 (68.531 / 74.742)* | *90.149 (82.451 / 105.330)* | *414,128 → 414,128* | *Đối chứng chậm hơn +27.1%* |
| *Đối chứng* | `mapping.mapster` | *67.939 (64.920 / 69.664)* | *89.819 (79.234 / 103.153)* | *826,776 → 826,776* | *Đối chứng chậm hơn +32.2%* |
| *Đối chứng* | `mapping.mapster-tool` | *7.239 (6.822 / 7.552)* | *9.121 (7.978 / 11.109)* | *624 → 624* | *Đối chứng chậm hơn +26.0%* |
| **Mediator** | `mediator.aster-generated` | 33.505 (32.187 / 34.194) | 42.696 (38.736 / 46.802) | 33,672 → 33,400 (`-272 B`) | Trôi chậm theo máy (`+27.4%`); alloc giảm nhẹ `-272 B` |
| **Mediator** | `mediator.aster-runtime` | 32.130 (30.929 / 32.670) | 37.482 (35.488 / 40.170) | 53,792 → 53,792 | Trôi chậm theo máy (`+16.7%`) |
| *Đối chứng* | `mediator.martinothamar` | *27.887 (26.680 / 28.159)* | *35.056 (33.129 / 38.095)* | *34,032 → 34,032* | *Đối chứng chậm hơn +25.7%* |
| *Đối chứng* | `mediator.mediatr` | *33.956 (33.207 / 35.099)* | *40.040 (37.348 / 41.899)* | *266,272 → 266,272* | *Đối chứng chậm hơn +17.9%* |
| *Đối chứng* | `mediator.foundatio` | *47.980 (44.980 / 48.914)* | *57.957 (52.550 / 63.342)* | *247,584 → 247,936* | *Đối chứng chậm hơn +20.8%* |
| *Đối chứng* | `mediator.masstransit` | *212.180 (208.800 / 215.338)* | *244.798 (235.606 / 251.903)* | *708,488 → 708,488* | *Đối chứng chậm hơn +15.4%* |
| *Đối chứng* | `mediator.wolverine` *(IHost+Roslyn)* | *1,274.160 (1,255.250 / 1,299.320)* | *1,451.056 (1,408.939 / 1,525.390)* | *15,229,488 → 15,273,152* | *Đối chứng chậm hơn +13.9%* |

### 9.2. Mediator (`Aster.Benchmarks.Comparison`, 3× lặp, `ResolveOnce` & `ScopePerRequest`)

Nguồn: `artifacts/p11-step5/micro-before/mediator/summary.json` (`ccaef79`) vs `artifacts/p11-step5/micro-after/mediator/summary.json` (`15b7951`).

| Suite | Method | Before Mean ± Error (`Min–Max`, Med) | After Mean ± Error (`Min–Max`, Med) | Alloc (B → B) | Kết luận thống kê |
|---|---|---:|---:|---:|---|
| **ResolveOnce** | `Publish_TwoHandlers_AsterRuntime` | **38.38 ± 0.58 ns** (`36.46–39.79`, 38.45) | **34.25 ± 0.59 ns** (`33.67–35.94`, 34.36) | 48 → 48 | **NHANH HƠN (-10.8%)**: không chồng cả `Min–Max` lẫn `Mean ± Error` |
| **ResolveOnce** | `Publish_TwoHandlers_AsterGenerated` | 36.82 ± 0.67 ns (`36.36–38.07`, 36.72) | 33.61 ± 0.67 ns (`33.33–39.06`, 33.55) | 48 → 48 | `Min–Max` **chồng lấn** (`36.36–38.07` vs `33.33–39.06`) `->` không khẳng định cải thiện |
| **ResolveOnce** | `Publish_TwoHandlers_MediatR` | 87.51 ± 1.74 ns (`87.20–96.21`, 87.22) | 94.46 ± 1.90 ns (`88.86–94.87`, 92.31) | 440 → 440 | `Min–Max` chồng lấn (đối chứng) |
| **ResolveOnce** | `Publish_TwoHandlers_Mediator` | 57.48 ± 0.67 ns (`55.11–58.55`, 57.51) | 57.80 ± 0.75 ns (`55.03–57.88`, 57.63) | 88 → 88 | `Min–Max` chồng lấn (đối chứng) |
| **ResolveOnce** | `Publish_TwoHandlers_MassTransit` | 2.92 ± 0.06 µs (`2.81–3.16`, 2.94) | 3.09 ± 0.06 µs (`2.92–3.17`, 3.08) | 5,976 → 5,976 | `Min–Max` chồng lấn (đối chứng) |
| **ResolveOnce** | `Send_NoBehavior_AsterRuntime` | **35.01 ± 0.72 ns** (`34.53–38.33`, 35.15) | **33.65 ± 0.69 ns** (`30.07–34.30`, 33.45) | 168 → 168 | `Min–Max` **không chồng** (`30.07–34.30` < `34.53–38.33`), nhưng `Mean ± Error` lượt median **chồng nhẹ** (`34.29..35.73` vs `32.96..34.34`) `->` *cải thiện biên (borderline)* |
| **ResolveOnce** | `Send_NoBehavior_AsterGenerated` | 35.42 ± 0.73 ns (`33.69–40.45`, 35.22) | 31.98 ± 0.71 ns (`31.40–35.24`, 32.00) | 168 → 168 | `Min–Max` **chồng lấn** `->` không khẳng định cải thiện |
| **ResolveOnce** | `Send_NoBehavior_MediatR` | 47.54 ± 0.94 ns (`46.33–55.05`, 47.27) | 51.82 ± 1.01 ns (`50.85–56.31`, 51.78) | 200 → 200 | `Min–Max` chồng lấn (đối chứng) |
| **ResolveOnce** | `Send_NoBehavior_Mediator` | 32.62 ± 0.68 ns (`31.91–35.11`, 32.52) | 37.58 ± 0.76 ns (`37.55–40.30`, 37.68) | 88 → 88 | Đối chứng chậm hơn không chồng lấn (`+15.2%`) |
| **ResolveOnce** | `Send_NoBehavior_MassTransit` | 21.88 ± 0.58 µs (`21.81–25.46`, 22.66) | 24.96 ± 0.49 µs (`24.80–26.25`, 25.09) | 12,410 → 12,413 | `Min–Max` chồng lấn (đối chứng) |
| **ResolveOnce** | `Send_TwoBehaviors_AsterRuntime` | 94.75 ± 2.14 ns (`85.77–96.44`, 94.65) | 86.16 ± 2.27 ns (`83.60–87.53`, 84.30) | **400 → 392** (`-8 B`) | Latency `Min–Max` **chồng lấn** `->` không kết luận nhanh hơn; **giảm tất định `-8 B`** |
| **ResolveOnce** | `Send_TwoBehaviors_AsterGenerated` | 91.91 ± 1.64 ns (`83.39–94.96`, 92.04) | 86.39 ± 1.69 ns (`82.68–88.94`, 86.65) | **400 → 392** (`-8 B`) | Latency `Min–Max` **chồng lấn** `->` không kết luận nhanh hơn; **giảm tất định `-8 B`** |
| **ResolveOnce** | `Send_TwoBehaviors_MediatR` | 120.86 ± 2.45 ns (`109.56–123.96`, 119.51) | 122.17 ± 2.42 ns (`119.53–133.73`, 121.82) | 584 → 584 | `Min–Max` chồng lấn (đối chứng) |
| **ResolveOnce** | `Send_TwoBehaviors_Mediator` | 67.93 ± 1.39 ns (`59.14–71.80`, 67.37) | 71.16 ± 1.48 ns (`70.72–73.18`, 71.10) | 368 → 368 | `Min–Max` chồng lấn (đối chứng) |
| **ResolveOnce** | `Send_TwoBehaviors_MassTransit` | 23.90 ± 0.46 µs (`23.55–26.04`, 23.80) | 26.12 ± 0.47 µs (`26.12–27.23`, 26.26) | 13,022 → 13,021 | Đối chứng chậm hơn không chồng lấn (`+9.3%`) |
| **ScopePerReq** | `Publish_TwoHandlers_AsterRuntime` | 101.89 ± 1.79 ns (`97.69–109.21`, 102.05) | 102.68 ± 1.58 ns (`100.08–109.14`, 102.87) | 216 → 216 | Chồng lấn `->` không khác biệt có ý nghĩa |
| **ScopePerReq** | `Publish_TwoHandlers_AsterGenerated` | 107.60 ± 2.06 ns (`99.42–112.41`, 107.48) | 99.58 ± 1.40 ns (`97.44–103.88`, 99.49) | 216 → 216 | `Min–Max` **chồng lấn** (`99.42` vs `103.88`) `->` không kết luận nhanh hơn |
| **ScopePerReq** | `Publish_TwoHandlers_MediatR` | 156.80 ± 3.06 ns (`155.61–171.32`, 155.66) | 181.09 ± 3.66 ns (`163.41–188.46`, 180.85) | 600 → 600 | `Min–Max` chồng lấn (đối chứng) |
| **ScopePerReq** | `Publish_TwoHandlers_Mediator` | 136.96 ± 2.48 ns (`126.74–137.34`, 136.22) | 137.04 ± 1.83 ns (`133.00–141.60`, 137.20) | 280 → 280 | Chồng lấn (đối chứng) |
| **ScopePerReq** | `Publish_TwoHandlers_MassTransit` | 2.60 ± 0.04 µs (`2.46–2.63`, 2.61) | 2.60 ± 0.05 µs (`2.59–2.63`, 2.62) | 5,000 → 5,000 | Chồng lấn (đối chứng) |
| **ScopePerReq** | `Send_NoBehavior_AsterRuntime` | 112.07 ± 2.18 ns (`100.75–112.92`, 111.94) | 108.05 ± 2.21 ns (`107.96–109.26`, 109.90) | 408 → 408 | Chồng lấn `->` không khác biệt có ý nghĩa |
| **ScopePerReq** | `Send_NoBehavior_AsterGenerated` | 108.07 ± 1.49 ns (`101.89–118.51`, 107.60) | 110.06 ± 2.23 ns (`102.65–112.04`, 110.49) | 408 → 408 | Chồng lấn `->` không khác biệt có ý nghĩa |
| **ScopePerReq** | `Send_NoBehavior_MediatR` | 127.23 ± 2.57 ns (`110.94–135.29`, 127.29) | 122.17 ± 2.48 ns (`119.94–143.15`, 121.95) | 432 → 432 | Chồng lấn (đối chứng) |
| **ScopePerReq** | `Send_NoBehavior_Mediator` | 105.74 ± 1.46 ns (`95.61–109.00`, 105.85) | 102.03 ± 1.60 ns (`99.34–108.56`, 102.05) | 256 → 256 | Chồng lấn (đối chứng) |
| **ScopePerReq** | `Send_NoBehavior_MassTransit` | 23.47 ± 0.80 µs (`20.27–23.58`, 23.87) | 24.78 ± 0.50 µs (`23.94–25.44`, 25.21) | 12,542 → 12,547 | Đối chứng chậm hơn không chồng lấn (`+5.6%`) |
| **ScopePerReq** | `Send_TwoBehaviors_AsterRuntime` | 159.39 ± 3.23 ns (`148.09–182.32`, 159.26) | 157.45 ± 3.15 ns (`155.17–171.77`, 157.37) | **640 → 632** (`-8 B`) | Latency **chồng lấn** `->` không kết luận nhanh hơn; **giảm tất định `-8 B`** |
| **ScopePerReq** | `Send_TwoBehaviors_AsterGenerated` | 156.84 ± 3.12 ns (`142.94–163.59`, 155.66) | 155.65 ± 3.15 ns (`152.07–171.23`, 153.33) | **640 → 632** (`-8 B`) | Latency **chồng lấn** `->` không kết luận nhanh hơn; **giảm tất định `-8 B`** |
| **ScopePerReq** | `Send_TwoBehaviors_MediatR` | 206.47 ± 4.03 ns (`187.74–207.35`, 206.90) | 198.26 ± 3.98 ns (`197.36–216.58`, 196.88) | 816 → 816 | Chồng lấn (đối chứng) |
| **ScopePerReq** | `Send_TwoBehaviors_Mediator` | 128.58 ± 2.33 ns (`114.50–152.25`, 128.30) | 127.33 ± 2.52 ns (`126.81–139.91`, 126.63) | 536 → 536 | Chồng lấn (đối chứng) |
| **ScopePerReq** | `Send_TwoBehaviors_MassTransit` | 24.42 ± 0.49 µs (`24.34–26.21`, 24.36) | 26.95 ± 0.53 µs (`26.49–27.79`, 27.00) | 13,164 → 13,165 | Đối chứng chậm hơn không chồng lấn (`+10.4%`) |

### 9.3. Messaging (`Aster.Benchmarks.Messaging`, 5× lặp — Step 4B `12baef7` vs Step 5.3 After `15b7951`)

Nguồn: `artifacts/p11-step4/bench-messaging/summary.json` vs `artifacts/p11-step5/micro-after/messaging/summary.json`.

| Class | Method | Step 4B Mean ± Error (`Min–Max`, Alloc) | Step 5.3 After Mean ± Error (`Min–Max`, Alloc) | Kết luận (tính cả host drift `+6.4%`) |
|---|---|---:|---:|---|
| `A1` | `NoiseFloor` | 9.71 ± 0.24 ns (`9.13–10.76`, 0 B) | 13.26 ± 1.03 ns (`11.43–15.64`, 0 B) | Trôi nền chậm hơn (không chồng) |
| `A1` | `PublishConsume_Single` | 28.26 ± 2.43 µs (`14.30–39.34`, 1,583 B) | 39.30 ± 2.77 µs (`31.64–43.20`, 1,620 B) | **Chồng lấn** (`14.30–39.34` vs `31.64–43.20`) `->` inconclusive |
| `A2` | `NoiseFloor` | 0.40 ± 0.03 ns (`0.35–0.50`, 0 B) | 0.57 ± 0.04 ns (`0.52–0.71`, 0 B) | Trôi nền chậm hơn (không chồng) |
| `A2` | `SinglePublish_100` | 2.55 ± 0.10 µs (`2.43–2.74`, 1,140 B) | 2.92 ± 0.12 µs (`2.87–3.42`, 1,140 B) | Chậm hơn không chồng (`+14.5%`, tương ứng drift máy; alloc giữ nguyên `1,140 B`) |
| `A2` | `PublishBatch_100` | 3.41 ± 0.10 µs (`3.27–3.71`, 1,166 B) | 3.89 ± 0.16 µs (`3.32–4.08`, 1,165 B) | **Chồng lấn** (`3.27–3.71` vs `3.32–4.08`, alloc `1,166 → 1,165 B`) `->` inconclusive |
| `A3` | `EnvelopeBuildOnly` | 373.53 ± 7.37 ns (`365.84–384.37`, 672 B) | 455.21 ± 7.63 ns (`389.28–490.44`, 672 B) | Chậm hơn không chồng (trôi máy; alloc `672 B` không đổi) |
| `A3` | `EnvelopeBuildAndNoOpOutboxStore` | 378.14 ± 7.47 ns (`375.53–399.34`, 672 B) | 449.08 ± 7.49 ns (`395.93–487.52`, 672 B) | **Chồng lấn** (`375.53–399.34` vs `395.93–487.52`) `->` inconclusive |
| `A4` | `Baseline_StjDirect` *(đối chứng)* | **222.32 ± 4.25 ns** (`219.09–225.71`, 232 B) | **236.50 ± 4.32 ns** (`234.20–272.99`, 232 B) | **Host drift +6.4% không chồng lấn** (`234.20 > 225.71`) |
| `A4` | `Serialize_Small_SourceGen` | 222.93 ± 3.27 ns (`222.23–231.84`, 232 B) | 242.33 ± 4.59 ns (`235.77–267.77`, 232 B) | Trôi theo `Baseline_StjDirect` (alloc `232 B` không đổi) |
| `B1` | `ASTER PublishConsume_Default_Serialized` | 27.72 ± 3.08 µs (`26.03–37.20`, 1,632 B) | 32.79 ± 1.79 µs (`29.97–36.14`, 1,632 B) | **Chồng lấn** (`26.03–37.20` vs `29.97–36.14`, alloc `1,632 B` không đổi) |
| `B1` | `ASTER PublishConsume_ForceSerialize` | 29.73 ± 3.64 µs (`22.21–37.17`, 1,612 B) | 35.80 ± 2.56 µs (`26.98–36.48`, 1,630 B) | **Chồng lấn** (`22.21–37.17` vs `26.98–36.48`) |
| `B1` | `MassTransit Default_Serialized` *(đối chứng)* | 123.66 ± 5.91 µs (`112.29–124.35`, 16,440 B) | 142.06 ± 7.47 µs (`129.85–151.71`, 16,440 B) | Đối chứng trôi chậm +14.9% (không chồng) |
| `B1` | `Wolverine Default_ClrPassThrough` *(đối chứng)* | 9.92 ± 0.75 µs (`8.59–13.95`, 1,396 B) | 13.50 ± 1.49 µs (`10.08–22.48`, 1,400 B) | **Chồng lấn** (đối chứng) |
| `B2` | `ASTER Workflow_ThreeStep` | 56.39 ± 2.27 µs (`46.45–60.83`, 3,392 B) | 63.71 ± 2.63 µs (`57.82–66.31`, 3,392 B) | **Chồng lấn** (`46.45–60.83` vs `57.82–66.31`, alloc `3,392 B` không đổi) |
| `B2` | `MassTransit Workflow_ThreeStep` *(đối chứng)* | 230.72 ± 24.93 µs (`223.82–254.06`, 45,392 B) | 271.30 ± 30.44 µs (`250.97–279.78`, 45,264 B) | **Chồng lấn** (đối chứng) |
| `B2` | `Wolverine Workflow_ThreeStep` *(đối chứng)* | 46.08 ± 2.03 µs (`44.04–47.61`, 3,452 B) | 53.06 ± 3.38 µs (`52.13–57.33`, 3,445 B) | Đối chứng trôi chậm +15.1% (không chồng) |

- **Kết luận trung thực Step 5.3:**
  - **Được chứng minh rõ ràng (không chồng lấn / bất chấp trôi nền chậm):**
    1. `mapping.aster-generated` **Cold Start** giảm **`26.678 → 16.905 ms`** (`P90_after 19.408 < Min_before 25.981 ms`, **-36.6%** latency) và giảm cấp phát **`54,672 → 32,448 B`** (**-40.6%**).
    2. `MediatorResolveOnceBenchmarks.Publish_TwoHandlers_AsterRuntime` giảm **`38.38 ± 0.58 → 34.25 ± 0.59 ns`** (`36.46–39.79` vs `33.67–35.94 ns`, **-10.8%**, không chồng lấn cả `Min–Max` lẫn `Mean ± Error`).
    3. `Send_TwoBehaviors_*` (`AsterRuntime` & `AsterGenerated`, cả `ResolveOnce` và `ScopePerRequest`) giảm tất định **`-8 B`** (`400 → 392 B`, `640 → 632 B`).
  - **Không kết luận cải thiện (chồng lấn hoặc do host drift):** Toàn bộ các case `AsterGenerated` khác trong `Aster.Benchmarks.Comparison`, `ScopePerRequest` latency, `mediator` cold-start latency, và toàn bộ `Aster.Benchmarks.Messaging` (`A1`, `A2`, `A3`, `B1`, `B2`) đều **chồng lấn** hoặc bị dịch lên tương đương mức trôi nền (`Baseline_StjDirect +6.4%`, `MassTransit/Wolverine +15%`) `->` **không khẳng định tăng tốc** ở các mục này.

---

## 10. Tổng kết các cải tiến Phase 11 được chứng minh (Không chồng lấn)

1. **RabbitMQ E2E Prefetch & Kết nối tách rời (`ADR-038`, `R11-01`):** Nâng prefetch mặc định từ `64` lên `Clamp(Max(256, concurrency * 64), 1, 1024)` cùng `SeparateConsumerConnection = true` đưa `rabbitmq.e2e` từ **`10,684.9`** (`9,139.9–11,328.7 msg/s`) lên **`22,156.7 msg/s`** (`21,477.9–25,039.8`, **~2.07×**), giảm `p50` từ **`4,481.02 ms`** xuống **`197.89 ms`** (**~22.6×**), `p99` từ `6,201.34 ms` xuống `495.10 ms`, `0` mất / `0` trùng.
2. **Outbox Enqueue-Batch (`ADR-036`) & `EnableRetryOnFailure` (Step 5.1):** `PostgreSQL` đạt `8,945.5 msg/s` (~`3.4×` vs single), `MongoDB` đạt `22,713.7 msg/s` (~`12.4×` vs single), `SQL Server` đạt `4,847.5 msg/s` (3/3 PASS, ~`3.46×` vs single) — tất cả đều không chồng lấn.
3. **Transactional Inbox `OUTPUT 1` (`ADR-037`):** `inbox.sqlserver` (`InsertFirst`, 20% duplicate) tăng từ `1,218.0` (`report-p10`) lên **`1,598.1 msg/s`** (`1,515.3–1,606.3`), nhanh hơn `CheckFirst` (`1,444.4`, `1,407.5–1,473.5`) ở ngưỡng 20% trùng.
4. **C1/C2 RabbitMQ thật vs MassTransit `8.5.12` & Wolverine `6.67.0` (`ccaef79`) và quét `PublisherChannelCount` (`R11-03`, `0fd985a`):** Ở C1 (`single`), ba thư viện chồng lấn thông lượng (`3.67k–4.04k`), ASTER cấp phát thấp nhất (`7,235 B/msg`). Ở C2 (2 chặng) với mặc định `PublisherChannelCount = 16`, MassTransit (`2,843.1`) và Wolverine (`2,680.4`, `240` duplicates do `.BufferedInMemory()` + `BackPressureSweeper` 2s + `DrainWaitForPrefetch = false`) thông lượng cao hơn ASTER (`2,031.0`), nhưng ASTER có `p50`/`p99` thấp hơn không chồng lấn so với MassTransit, `0` duplicates, và bộ nhớ thấp hơn **~4.1×** vs MassTransit. Khi mở `PublisherChannelCount = 32` cho C2 (`32` publisher đồng thời), thông lượng ASTER tăng **+71.2%** (`1,996.7 -> 3,417.6 msg/s` ở `p64`) / **+70.5%** (`2,018.0 -> 3,440.6` ở `p1024`) và `p50` giảm **-86.8%..-92.0%** (`7/7` chỉ số không chồng lấn); nâng tiếp lên `64` cắt thêm `p50` xuống `71.55–76.16 ms` (`-69.3% / -36.9%` không chồng lấn). Vì `R11-03`, mặc định giữ nguyên `Clamp(ProcessorCount, 1, 16)` và nâng trần cấu hình lên `1..128`.
5. **Tối ưu vi mô có xác nhận (Step 5.3):** `mapping.aster-generated` cold-start nhanh hơn **-36.6%** (`26.678 → 16.905 ms`) và ít alloc **-40.6%** (`54,672 → 32,448 B`); `Publish_TwoHandlers_AsterRuntime` nhanh hơn **-10.8%** (`38.38 → 34.25 ns`); `Send_TwoBehaviors` giảm **`-8 B`**.

---

## 11. Tái lập kết quả (Reproduce)

```powershell
# 1. Messaging BDN 5 lần lặp ghim P-core
pwsh -NoProfile -File eng/scripts/bench.ps1 -Project Aster.Benchmarks.Messaging -Job default -Repeat 5 -Seed 20261203 -Affinity auto -CopyTo artifacts/p11-step4/bench-messaging

# 2. A4 Serializer (gồm Newtonsoft)
pwsh -NoProfile -File eng/scripts/bench.ps1 -Project Aster.Benchmarks.Messaging -Filter "*A4AsterSerializerBenchmarks*" -Job default -Repeat 5 -Seed 20261203 -Affinity auto -CopyTo artifacts/p11-step5/bench-a4

# 3. Mediator Comparison & Cold Start
pwsh -NoProfile -File eng/scripts/bench.ps1 -Project Aster.Benchmarks.Comparison -Filter "*Mediator*Benchmarks*" -Job default -Repeat 3 -Seed 20261203 -Affinity auto -CopyTo artifacts/p11-step5/micro-after/mediator
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.ColdStart -- --runs 20

# 4. RabbitMQ E2E (prefetch=1024, separate connections=true) & Outbox SQL Server Enqueue-Batch
dotnet run -c Release --project tests/Load/Aster.LoadHarness -- --scenario rabbitmq.e2e --messages 100000 --warmup 5000 --payload-bytes 512 --producers 16 --consumer-concurrency 16 --publish-mode batch --batch-size 100 --rabbit-separate-connections true --prefetch 1024 --repeat 3 --max-duration 1800s --affinity auto
dotnet run -c Release --project tests/Load/Aster.LoadHarness -- --scenario outbox.sqlserver.enqueue-batch --messages 100000 --warmup 5000 --payload-bytes 512 --producers 16 --batch-size 100 --repeat 3 --max-duration 1800s --affinity auto

# 5. C1/C2 RabbitMQ PublisherChannelCount sweep (16/32/64 x prefetch 64/1024, R11-03)
dotnet run -c Release --project tests/Load/Aster.LoadHarness -- --scenario compare.rabbitmq.mediator.aster --messages 100000 --warmup 5000 --payload-bytes 512 --producers 16 --consumer-concurrency 16 --prefetch 64 --publish-mode single --rabbit-publisher-channels 32 --repeat 5 --max-duration 1800s --affinity auto
```
