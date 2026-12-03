# Báo cáo Benchmark & Load — Phase 10 (`1.0.0-rc.2`)

> **Trạng thái:** Báo cáo tổng hợp chính thức Phase 10 (`2026-12-02` – `2026-12-03`), cập nhật số đo cuối tại commit `49211db` (hoàn tất W5a & W5b). Một số cải tiến hậu `rc.2` được ghi nhận tại mục [Còn mở](#10-còn-mở).
> **Giới hạn phạm vi:** Toàn bộ số đo thực hiện trên **một máy trạm duy nhất** (với Docker Desktop / WSL2 cho các kịch bản broker & DB). **Không** suy diễn thành năng lực (capacity) môi trường production phân tán; chỉ dùng để so sánh trước/sau hoặc đối chiếu giữa các thư viện trên cùng máy và cùng cấu hình (`ADR-024`, `ADR-025`, `ADR-030`).

---

## 1. Môi trường đo

| Thành phần | Giá trị thực tế |
|---|---|
| **CPU** | 13th Gen Intel(R) Core(TM) i7-13700H 2.40 GHz (14 physical / 20 logical cores) |
| **RAM** | 31.7 GiB |
| **Hệ điều hành** | Windows 11 (`Microsoft Windows 10.0.26300`, `10.0.26300.10075`, X64) |
| **Power plan** | High performance (`8c5e7fda-e8bf-4a96-9a85-a6e23a8c635c`) cho BDN (`Comparison`, `Frameworks`, `Messaging`) |
| **.NET SDK** | `11.0.100` (pin bởi `global.json`) |
| **.NET Runtime** | `.NET 10.0.12` (`10.0.1226.42308`, X64 RyuJIT `x86-64-v3`) cho BDN (`Comparison`, `Frameworks`, `Messaging` 5 lần ở cả `d24af85` và `49211db`), load `measure-final` (`d24af85`) và toàn bộ load `measure-final2` (`49211db`); `.NET 11.0.0` cho load `measure-p10` (`4daf346`) |
| **BenchmarkDotNet** | `0.15.8` (`DefaultJob`) |
| **Docker Desktop / Engine** | `27.2.0`, API `1.47`, WSL2 Kernel `5.15.153.1-microsoft-standard-WSL2`, Docker RAM `15.47 GB` |
| **Giới hạn container (Load)** | **2 CPU** (`NanoCPUs=2000000000`), **2 GiB RAM** (`Memory=2147483648`; `MSSQL_MEMORY_LIMIT_MB=2048` cho SQL Server), Ryuk bật |
| **Container images (pin digest)** | `rabbitmq:4.1-management` (`rabbitmq@sha256:abcf6bc2eb4ff990bf041e605c485938739c5c98c513e0bc30a0ae9d0664be45`)<br>`confluentinc/cp-kafka:7.9.0` (`confluentinc/cp-kafka@sha256:02170e46da5c36b1581cd42ebfbf2a55edae6348c62bc772bc2166841db745b2`)<br>`redis:7.4-alpine` (`redis@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe`)<br>`mcr.microsoft.com/mssql/server:2022-CU20-ubuntu-22.04` (`mcr.microsoft.com/mssql/server@sha256:7c29dfbac885ad7519e219c7fe4aee0e67283e21a10e9c252d13b0fbde1866f8`)<br>`postgres:17-alpine` (`postgres@sha256:6f30057d31f5861b66f3545d4821f987aacf1dd920765f0acadea0c58ff975b1`)<br>`mongo:8.0` (`mongo@sha256:479e85ced54ffb8a40dade1dcde2da2a9ae858515b9415e9cc54bfb8f0575d01`) |
| **Commits đã đo** | `4daf346` (`4daf3462a3f491052f6c5b51ee282c1af70b6e94`, sau W4): `Comparison`, `Frameworks`, `ColdStart`, và đợt `measure-p10`<br>`aefdc07`: kiểm chứng nhanh `outbox.mongodb.rabbitmq` sau `ix_claim_v2` (`measure-w5`)<br>`d24af85` (sau W5a): đợt đo `measure-final` (`kafka.publish`, `kafka.e2e`, `outbox.mongodb.rabbitmq`, `inbox.sqlserver`, E1/E2, và 5 lần `Aster.Benchmarks.Messaging`)<br>`49211db` (`49211dba82e2685576aace98a6f3dcf57e1f6cf5`, sau W5b): đợt đo cuối `measure-final2` (`rabbitmq.publish`, `rabbitmq.e2e` rerun, `kafka.e2e` rerun, `outbox.sqlserver.kafka`, `outbox.sqlserver.rabbitmq`, `outbox.postgresql.rabbitmq`, `outbox.mongodb.rabbitmq`, và 5 lần `Aster.Benchmarks.Messaging`) |

### Phiên bản thư viện đối chứng (`Directory.Packages.props`)

| Thư viện | Phiên bản | License | Phạm vi |
|---|---:|---|---|
| MediatR | `12.5.0` | Apache-2.0 | `Aster.Benchmarks.Comparison`, `ColdStart` |
| Mediator (`martinothamar`) | `3.0.2` | MIT | `Aster.Benchmarks.Comparison`, `ColdStart` |
| MassTransit / `MassTransit.RabbitMQ` | `8.5.12` | Apache-2.0 | `Aster.Benchmarks.Comparison`, `Messaging`, `ColdStart` |
| Foundatio.Mediator | `1.3.3` | MIT | `Aster.Benchmarks.Comparison.Foundatio`, `ColdStart` |
| WolverineFx / `WolverineFx.RuntimeCompilation` | `6.67.0` | MIT | `Aster.Benchmarks.Frameworks`, `Messaging`, `ColdStart` |
| AutoMapper | `14.0.0` | MIT | `Aster.Benchmarks.Comparison`, `ColdStart` |
| Riok.Mapperly | `4.3.1` | Apache-2.0 | `Aster.Benchmarks.Comparison`, `ColdStart` |
| Mapster / `Mapster.Tool` | `10.0.14` | MIT | `Aster.Benchmarks.Comparison`, `MappingModels`, `ColdStart` |

---

## 2. Phương pháp đo & Quy tắc kết luận

1. **Quy tắc kết luận ("nhanh hơn"):**
   - **BenchmarkDotNet đơn lượt** (`Comparison`, `Frameworks`): chỉ kết luận **"nhanh hơn"** khi hai khoảng **`Mean ± Error`** (với `Error` = nửa khoảng tin cậy 99.9% `ConfidenceInterval.Margin` của BDN) **không chồng lấn**; ngược lại ghi **"không khác biệt có ý nghĩa"** (`ADR-024 §7`).
   - **BenchmarkDotNet 5 lần lặp (`Aster.Benchmarks.Messaging`) và Load (`Aster.LoadHarness`):** báo **median kèm khoảng `min–max`**; chỉ kết luận **"nhanh hơn"** khi khoảng **`min–max` không chồng lấn** (`ADR-025`, `ADR-030 §2.6`).
2. **Load Harness (`Aster.LoadHarness`, `ADR-025`):**
   - Mỗi kịch bản chạy **3 lần** (`--repeat 3`, container mới mỗi lần qua Testcontainers; riêng hai lượt chẩn đoán E1/E2 ở `d24af85` chạy 1 lần, ghi rõ trong bảng).
   - Tham số nền: `warmup=5000`, `payload-bytes=512`, `producers=16`, `consumer-concurrency=16`, `prefetch=64`. Điều kiện hợp lệ: `status=PASSED` và `missingMessages=0` (bản trùng lặp được đếm riêng theo ngữ nghĩa **at-least-once**).
   - Theo ruling `R10-22`, số "trước" (mặc định `rc.1`: `publish-mode=single`, `outbox-concurrency=1`, `outbox-batch=50`, Kafka tuning mặc định) được đo bằng chính harness trên `4daf346` với đường code C=1 giữ nguyên hành vi `rc.1`.
   - Testcontainers **không** báo cáo CPU% của container broker/DB (chỉ có CPU% process client).
3. **Messaging BDN (`Aster.Benchmarks.Messaging`, `ADR-030` R30-6, R30-9, R10-25):**
   - Chạy **5 lần lặp độc lập** (`rep1`..`rep5`). Trong mỗi lần lặp, tất cả 10 lớp benchmark được chạy bằng `--filter` từng lớp (mỗi lớp một process riêng, mỗi `B1*`/`B2*` chỉ dựng **1 host** trong `[GlobalSetup]`), thứ tự chạy xáo trộn ngẫu nhiên với **seed cố định `20261203`**.
   - GC đặt đồng nhất `[GcServer(false)]`, `[GcConcurrent(false)]`.
   - Các suite async có latch (`A1`, `A2`, `B1`, `B2`) gắn `[InvocationCount(..., unrollFactor: 1)]` + `[IterationCleanup]` với `TaskCompletionSource(RunContinuationsAsynchronously)`. Hai suite đồng bộ ngắn (`A3`, `A4`) **không** gắn `[InvocationCount]`/`[IterationCleanup]` để BDN tự chọn số lần gọi cho TieredPGO warmup đầy đủ (`R10-25`).
   - Báo cáo kèm `NoiseFloor` và tốc độ cấp phát nền của host rảnh (`idleAllocBytesPerMs` đo 1 giây trong `[GlobalSetup]`).
4. **Mediator, Mapping & Cold Start (`ADR-024`):**
   - Bỏ `[IterationSetup]` khỏi toàn bộ benchmark Mediator; chia thành `MediatorResolveOnceBenchmarks` (1 scope sống suốt benchmark) và `MediatorScopePerRequestBenchmarks` (tạo/hủy `AsyncServiceScope` mỗi invocation). `Foundatio.Mediator` cô lập trong `Aster.Benchmarks.Comparison.Foundatio`; `WolverineFx` tách bảng riêng trong `Aster.Benchmarks.Frameworks`.
   - Mọi mapping fixture không có cặp tên flatten và đã tắt flattening ở các thư viện hỗ trợ; parity JSON với `HandWritten` là điều kiện bắt buộc trong `[GlobalSetup]`.
   - Cold start (`Aster.Benchmarks.ColdStart`): publish Release một lần (không dùng ReadyToRun), chạy tuần tự **`--runs 20`** process con cho mỗi case, đo `tFirstResultMs` (từ đầu `Main` tới kết quả đầu tiên), `tSinceProcessStartMs` và `allocBytes`.
5. **Quy tắc làm tròn & đơn vị bộ nhớ:**
   - Mọi số liệu tổng hợp tự tính (median, min–max, tóm tắt `µs`/`KB`) dùng thống nhất quy tắc **round-half-even** (`MidpointRounding.ToEven` trên giá trị thập phân trước khi làm tròn).
   - Đơn vị bộ nhớ trong các bảng/tóm tắt tự tính dùng hệ thập phân **`1 KB = 1,000 B`** (như `inbox.sqlserver`, tóm tắt `B1`/`B2`); riêng cột `Allocated` trích từ BenchmarkDotNet ở `Collection1000` giữ nguyên nhãn `KB` của BDN (tương đương `KiB = 1,024 B`) kèm số byte gốc (`72,112 B`, `80,656 B`).

---

## 3. Phần thay thế từ `report-p6.md` (Superseded)

- Mục **`MediatorComparisonBenchmarks`** trong [`docs/benchmarks/report-p6.md`](report-p6.md) đã được đánh dấu **superseded** theo `ADR-024`: benchmark cũ tạo `IServiceScope` trong `[IterationSetup]` khiến BenchmarkDotNet ép `InvocationCount=1, UnrollFactor=1` (thời gian đo nằm ở dải microsecond và nhiễu timer không dùng để kết luận tốc độ).
- Thay thế chính thức trong báo cáo này tại [Mục 6](#6-mediator--framework-reference-wolverine): `MediatorResolveOnceBenchmarks`, `MediatorScopePerRequestBenchmarks`, `FoundatioResolveOnceBenchmarks`, `FoundatioScopePerRequestBenchmarks`, và `FrameworkReferenceBenchmarks`.
- Lưu ý: Số liệu **Mapping** (Flat10, Nested3+List10) và **ASTER Hot Path vs W0** trong `report-p6.md` vẫn giữ nguyên giá trị lịch sử trên commit `21a2616`; báo cáo này bổ sung bộ 7 kịch bản Mapping đầy đủ (kèm `Mapster` / `Mapster.Tool`) tại commit `4daf346`.

---

## 4. Load Harness — Kết quả trước / sau (W2–W5)

> **Lưu ý đọc bảng:**
> - **Kafka "trước"** (`kafka.publish`, `kafka.e2e`, `outbox.sqlserver.kafka` ở `4daf346`) được chạy với **`20,000` message** và `--max-duration 1800s` (do `kafka.e2e` cũ chỉ đạt ~57 msg/s); các đợt **"sau"** (`d24af85` và `49211db`) chạy đủ **100,000 message**.
> - Các giới hạn `--max-duration` (`600s` mặc định của `eng/scripts/load.ps1` cho các kịch bản không truyền tham số, `1800s` cho nhóm `kafka.*` / `outbox.sqlserver.kafka` trong script `measure-p10-load2.ps1` và toàn bộ các đợt `measure-final.ps1` / `measure-final2`) được lấy trực tiếp từ **lệnh chạy (script đo)**, không suy từ log Testcontainers (log chỉ ghi thời điểm container dừng/hủy thực tế).
> - Các kịch bản `outbox.sqlserver.rabbitmq`, `outbox.postgresql.rabbitmq`, `outbox.mongodb.rabbitmq` ở chế độ **"trước"** (`C=1`, `outbox-batch=50`, 100k message) đều vượt `--max-duration 600s` (**TIMEOUT**).
> - Với các kịch bản **outbox drain**, số chính là **`drainMessagesPerSecond`** (chỉ tính pha rút từ DB ra broker, không gộp thời gian seed; ở `@49211db`, `messagesPerSecond` và `drainMessagesPerSecond` trùng nhau tới 0.1 msg/s, ngoại trừ giá trị min của `outbox.sqlserver.kafka` là `2,169.7` vs `2,169.8`).
> - `outbox.sqlserver.kafka` 100k ở `d24af85` (trước W5b) bị `TIMEOUT` ở `1,801.06s` (nhận `23,800/100,000`, ~15 msg/s); sau khi sửa chunking ở `ADR-034` (`w5-outbox-kafka`), lượt đo cuối `@49211db` hoàn tất **3/3** với drain **`2,237.5 msg/s`** (`2,169.8–2,332.8`).
> - **Bản bị loại và hiện tượng warmup ở `@49211db`:** Hai lượt đo đầu `load-rabbitmq.e2e` (`11,152.3 msg/s`, `3,147.4–11,901.0`, run 2 sụt xuống `3,147.4 msg/s` và `p99 = 26,509.31 ms`) và `load-kafka.e2e` (`33,236.4 msg/s`, `32,560.9–34,796.0`) chạy lúc **máy thiếu RAM** ⇒ **bị loại** khỏi bảng chính, thay bằng bản chạy lại khi máy rảnh (`load-rerun-rabbitmq.e2e` và `load-rerun-kafka.e2e`). Trong `load-rerun-kafka.e2e`, run 1 đạt `12,719.8 msg/s` (`p50 = 79.23 ms`, `p99 = 4,202.50 ms` ≈ `4.2 s`) do warmup/rebalance trước khi run 2 (`38,451.9`) và run 3 (`38,492.5`) ổn định; báo cáo vẫn giữ đủ cả 3 run (không loại tùy tiện).

### Bảng tổng hợp Load (median và `min–max` qua 3 lần lặp)

| Scenario | Trước (`4daf346`, mặc định `rc.1`) | Sau — trước W5b (`4daf346` / `d24af85`) | Sau — cuối W5b (`@49211db`) | p50 / p99 cuối (median, ms) | Trùng / Thiếu (cuối) | Trạng thái & Kết luận |
|---|---|---|---|---:|---:|---|
| `rabbitmq.publish` | **2,871.8 msg/s** (2,834.3–3,235.6) · 100k, `single` | **35,998.2 msg/s** (28,788.4–40,548.2) · `4daf346`, 100k, `batch=100` | **38,001.5 msg/s** (32,315.7–39,008.6) · 100k, `batch=100` | 44.10 / 83.58 | 0 / 0 | **PASSED (3/3)** · Nhanh hơn ~13.2× vs `rc.1`; không khác biệt có ý nghĩa vs trước W5b (khoảng chồng) |
| `rabbitmq.e2e` | **2,691.4 msg/s** (2,537.0–2,745.8) · 100k, `single` | **10,020.3 msg/s** (9,489.5–10,067.3) · `4daf346`, 100k, `batch=100` | **11,607.1 msg/s** (10,952.3–11,774.3) · 100k, `batch=100`, `ADR-035` *(rerun máy rảnh)* | 4,067.33 / 5,677.06 | 0 / 0 | **PASSED (3/3)** · Nhanh hơn **+15.8% (~+16%)** vs trước W5b (khoảng không chồng) và ~4.3× vs `rc.1`; `p50 ~4.07 s`, consume vẫn là nghẽn (xem Còn mở) |
| `kafka.publish` | **1,031.1 msg/s** (1,028.5–1,047.9) · **20k**, `single`, `max-duration=1800s` | **48,256.6 msg/s** (46,448.5–48,972.9) · `d24af85`, **100k**, `batch=100`, `linger=5ms`, `lz4` | — *(không đo lại ở W5b; giữ số `d24af85`)* | 30.69 / 75.14 *(`d24af85`)* | 0 / 0 | **PASSED (3/3)** · Nhanh hơn ~46.8× vs `rc.1` |
| `kafka.e2e` | **57.0 msg/s** (52.8–211.4) · **20k**, `single`, `max-duration=1800s` | **39,765.1 msg/s** (38,566.8–41,873.5) · `d24af85`, **100k**, `batch=100`, `linger=5ms`, `lz4`, ADR-032 | **38,451.9 msg/s** (12,719.8–38,492.5) · **100k**, `batch=100`, `linger=5ms`, `lz4` *(rerun máy rảnh; run 1 warmup/rebalance)* | 33.22 / 78.98 | 0 / 0 | **PASSED (3/3)** · Khoảng không chồng vs `d24af85` (`12,719.8–38,492.5` vs `38,566.8–41,873.5`) do run 1 warmup/rebalance (`12,719.8 msg/s`, `p99 = 4.20 s`), **không khẳng định hồi quy**; 2 run ổn định đạt `38,451.9–38,492.5 msg/s` (~38.45–38.49k) |
| `redis.publish` | **19,240.3 msg/s** (14,354.3–20,513.1) · 100k, `single` | **130,130.8 msg/s** (85,760.7–140,871.2) · `4daf346`, 100k, `batch=100` | — *(không đo lại ở W5b; giữ số `4daf346`)* | 11.82 / 23.90 *(`4daf346`)* | 0 / 0 | **PASSED (3/3)** · Nhanh hơn ~6.8× vs `rc.1` (khoảng không chồng) |
| `redis.e2e` | **13,145.1 msg/s** (10,330.8–13,198.7) · 100k, `single` | **19,405.0 msg/s** (14,378.2–20,848.0) · `4daf346`, 100k, `batch=100` | — *(không đo lại ở W5b; giữ số `4daf346`)* | 2,691.07 / 4,399.10 *(`4daf346`)* | 0 / 0 | **PASSED (3/3)** · Nhanh hơn vs `rc.1` (khoảng không chồng) |
| `outbox.sqlserver.enqueue` | **1,454.2 msg/s** (1,338.6–1,504.1) · 100k, `C=1`, `outbox-batch=50` | **1,401.8 msg/s** (949.4–1,468.6) · `4daf346`, 100k, `C=8`, `outbox-batch=100` | — *(không đo lại ở W5b; giữ số `4daf346`)* | 10.03 / 24.48 *(`4daf346`)* | 0 / 0 | **PASSED (3/3)** · Không khác biệt có ý nghĩa (chồng khoảng; 16 writer enqueue) |
| `outbox.sqlserver.rabbitmq` | **TIMEOUT** (`>600s`, 100k, `C=1`, `outbox-batch=50`, không có JSONL) | **1,093.7 msg/s** (1,086.7–1,165.5) · `4daf346`, 100k, `C=8`, `outbox-batch=100` *(E2 `d24af85` ×1: **1,187.1**)* | **1,970.9 msg/s** (1,950.3–2,041.8) · **drain**, 100k, `C=8`, `outbox-batch=100`, `ADR-034` | 56,688.64 / 62,717.95 | 0 / 0 | **PASSED (3/3)** · Nhanh hơn ~1.8× vs trước W5b (khoảng không chồng) nhờ `ADR-034` |
| `outbox.sqlserver.kafka` | **TIMEOUT** (≈54 phút theo `progress.log` với `--max-duration 1800s` × lặp, dừng ở `00:53:26.70` trong log Testcontainers; `4daf346`, 20k, `C=1`, không có JSONL) | **TIMEOUT** (`1,801.06s`, nhận `23,800/100k` tại `d24af85`; tham khảo 20k: `445.5 msg/s` ở `4daf346` ×3, `312.4 msg/s` ở `d24af85` E1 ×1) | **2,237.5 msg/s** (2,169.8–2,332.8) · **drain**, 100k, `C=8`, `outbox-batch=100`, `ADR-034` | 53,411.84 / 64,815.10 | 0 / 0 | **PASSED (3/3)** · Giải quyết bottleneck chunk=8 (`ADR-034`): từ TIMEOUT → ~2.24k msg/s (~5.0× vs 20k `4daf346`) |
| `outbox.postgresql.enqueue` | **2,322.7 msg/s** (2,314.2–2,421.2) · 100k, `C=1`, `outbox-batch=50` | **2,598.8 msg/s** (2,579.7–2,716.4) · `4daf346`, 100k, `C=8`, `outbox-batch=100` | — *(không đo lại ở W5b; giữ số `4daf346`)* | 3.63 / 43.46 *(`4daf346`)* | 0 / 0 | **PASSED (3/3)** · Nhanh hơn nhẹ vs `rc.1` (khoảng không chồng) |
| `outbox.postgresql.rabbitmq` | **TIMEOUT** (`>600s`, 100k, `C=1`, `outbox-batch=50`, không có JSONL) | **1,083.1 msg/s** (1,059.6–1,095.7) · `4daf346`, 100k, `C=8`, `outbox-batch=100` | **2,475.9 msg/s** (2,462.4–2,817.7) · **drain**, 100k, `C=8`, `outbox-batch=100`, `ADR-034` | 40,828.93 / 41,615.36 | 0 / 0 | **PASSED (3/3)** · Nhanh hơn ~2.3× vs trước W5b (khoảng không chồng) nhờ `ADR-034` |
| `outbox.mongodb.enqueue` | **1,798.6 msg/s** (1,673.4–1,828.8) · 100k, `C=1`, `outbox-batch=50` | **1,831.4 msg/s** (1,760.6–1,842.5) · `4daf346`, 100k, `C=8`, `outbox-batch=100` | — *(không đo lại ở W5b; giữ số `4daf346`)* | 7.91 / 24.22 *(`4daf346`)* | 0 / 0 | **PASSED (3/3)** · Không khác biệt có ý nghĩa (chồng khoảng) |
| `outbox.mongodb.rabbitmq` | **TIMEOUT** (`>600s`, 100k, `C=1` và cả `C=8` với `ix_claim` cũ ở `4daf346`) | **1,035.4 msg/s** (902.1–1,233.7) · `d24af85`, 100k, `C=8`, `outbox-batch=100`, `ix_claim_v2` *(tại `aefdc07` ×3: **929.5**)* | **2,249.1 msg/s** (2,244.1–2,262.3) · **drain**, 100k, `C=8`, `outbox-batch=100`, `ix_claim_v2` + `ADR-034` | 106,037.25 / 165,412.86 | 0 / 0 | **PASSED (3/3)** · Nhanh hơn ~2.2× vs trước W5b (khoảng không chồng) nhờ `ADR-034` |
| `inbox.sqlserver` (`InsertFirst` vs `CheckFirst`, 20% trùng) | `InsertFirst`: **1,218.0 msg/s** (1,198.7–1,270.3) · `d24af85`, 80k duy nhất / 20k trùng | `CheckFirst`: **1,172.9 msg/s** (1,166.4–1,201.5) · `d24af85`, 80k duy nhất / 20k trùng | — *(không đo lại ở W5b; giữ số `d24af85`)* | `InsertFirst`: 13,451.26 / 15,220.74<br>`CheckFirst`: 16,531.46 / 17,137.66 | 60,000 (20k/lượt) / 0 | **PASSED (3/3)** · Ở tỉ lệ trùng 20%, khoảng min–max chồng lấn (`1,198.7–1,270.3` vs `1,166.4–1,201.5`): không khác biệt có ý nghĩa; `InsertFirst` ít p50/alloc hơn (`142.6` vs `150.0 KB/msg` với `1 KB = 1,000 B`, tức `142,595` vs `150,011 B` hay `139.3` vs `146.5 KiB`) vì 80% msg là mới |

> **Tham chiếu thêm các lượt đo trung gian & lượt bị loại:**
> - `kafka.publish` (`4daf346`, 20k, batch=100, linger=5ms, lz4): **35,118.0 msg/s** (19,705.2–39,567.6), `p50=44.35 ms`, `p99=86.91 ms`, 5 trùng (trên 60k tổng) / 0 thiếu.
> - `kafka.e2e` (`4daf346`, 20k, batch=100, linger=5ms, lz4, consumer cũ trước ADR-032): **52.9 msg/s** (46.7–55.4), `p50=16,465.92 ms`, `p99=351,797.25 ms`.
> - `inbox.sqlserver` (`4daf346`, `InsertFirst`): **1,494.9 msg/s** (1,483.0–1,500.4) trong `measure-p10/load-before/` (1,246.1 msg/s ở đợt chạy thứ hai `load-before-inbox.sqlserver/`); `CheckFirst`: **1,250.8 msg/s** (1,213.9–1,273.1). Kết luận đối đầu cùng commit `d24af85` nằm ở bảng chính trên.
> - **Bị loại ở `@49211db` (đo lúc máy thiếu RAM):** `load-rabbitmq.e2e` đạt **11,152.3 msg/s** (`3,147.4–11,901.0`, `p50 = 4,059.14 ms`, `p99 = 6,135.81 ms`; riêng run 2 sụt xuống `3,147.4 msg/s` với `p99 = 26,509.31 ms`); `load-kafka.e2e` đạt **33,236.4 msg/s** (`32,560.9–34,796.0`, `p50 = 43.58 ms`, `p99 = 91.01 ms`). Cả hai đều được thay bằng bản rerun khi máy rảnh trong bảng chính.

---

## 5. Messaging Micro-Benchmarks (`Aster.Benchmarks.Messaging`, 5 lần lặp, seed `20261203`)

Toàn bộ số liệu dưới đây tổng hợp từ 5 lần chạy độc lập (`rep1`..`rep5`) trên `DefaultJob` (`BenchmarkDotNet v0.15.8`, `.NET 10.0.12`, `[GcServer(false)]`, `[GcConcurrent(false)]`), trình bày hai cột **trước W5b (`d24af85`)** và **sau W5b (`@49211db`)**. Mỗi ô ghi **median (`min–max`)** qua 5 lần.

> **Kiểm soát nhiễu & các lượt chạy loại bỏ ở `@49211db`:**
> - Các thư mục `rep2-standby` (`Baseline_StjDirect = 384.01 ns` — `rep2` gốc chạy xuyên Modern Standby) và `rep3-slow` (`356.78 ns`), `rep4-slow` (`372.89 ns`), `rep5-slow` (`352.62 ns` — `rep3–5` gốc chạy ngay sau khi máy thức dậy, đối chứng `Baseline_StjDirect` `353–373 ns` vs bình thường `~237 ns`) **không** được đưa vào tập kết quả mà đã chạy lại thành `rep2..rep5`.
> - Ngay trong tập `rep1..rep5` cuối, đối chứng `Baseline_StjDirect` từng lần lặp là **`316 / 238 / 237 / 348 / 349 ns`** (`316.08 / 238.30 / 237.24 / 348.15 / 348.70 ns`) ⇒ máy vẫn còn dao động giữa các lần chạy (nghi do CPU lai P-core/E-core trên `i7-13700H` — **giả thuyết, chưa xác nhận**). Vì vậy cần áp nghiêm quy tắc **"nhanh hơn chỉ khi `min–max` không chồng"**.

### 5.1. A1–A4 (ASTER-only, trước / sau W5b)

| Suite | Method | Mean trước W5b (`d24af85`) | Mean sau W5b (`@49211db`) | Allocated trước → sau W5b | Kết luận (quy tắc `min–max` không chồng) |
|---|---|---:|---:|---:|---|
| **A1** | `NoiseFloor` | **13.28 ns** (12.48–14.50) | **13.56 ns** (12.68–18.68) | **0 B** → **0 B** | Chồng lấn (sàn overhead harness) |
| **A1** | `PublishConsume_Single` | **56,231.11 ns** (52,567.12–78,427.94) | **38,548.51 ns** (36,453.80–81,479.19) | **2,176 B** (2,152–2,176) → **1,572 B** (1,561–1,616) | Mean chồng (vì `rep1 = 81.48 µs`) ⇒ không khẳng định nhanh hơn; **giảm alloc `-604 B` (~-27.8%, không chồng)**; idle alloc `13.069` → `13.010 B/ms` |
| **A2** | `NoiseFloor` | **0.48 ns** (0.45–0.52) | **0.51 ns** (0.42–0.71) | **0 B** → **0 B** | Chồng lấn (`OperationsPerInvoke = 100`) |
| **A2** | `SinglePublish_100` | **4,260.00 ns/msg** (3,783.12–4,394.82) | **3,367.94 ns/msg** (2,805.03–5,331.32) | **1,692 B/msg** (1,692–1,692) → **1,140 B/msg** (1,140–1,140) | Mean chồng ⇒ không khẳng định nhanh hơn; **giảm alloc `-552 B/msg` (~-32.6%, không chồng)** |
| **A2** | `PublishBatch_100` | **5,836.46 ns/msg** (5,666.35–6,153.83) | **4,598.96 ns/msg** (3,806.83–7,353.57) | **1,797 B/msg** (1,797–1,797) → **1,166 B/msg** (1,166–1,166) | Mean chồng ⇒ không khẳng định nhanh hơn; **giảm alloc `-631 B/msg` (~-35.1%, không chồng)**; chênh với `SinglePublish_100` ở `@49211db` chồng khoảng Mean và chỉ còn `+26 B/msg` |
| **A3** | `NoiseFloor` | **0.10 ns** (0.06–0.27) | **0.18 ns** (0.03–0.37) | **0 B** → **0 B** | Chồng lấn (BDN auto-tune `InvocationCount`, R10-25) |
| **A3** | `EnvelopeBuildOnly` | **471.03 ns** (456.32–475.57) | **419.45 ns** (398.66–546.85) | **672 B** → **672 B** | Chồng lấn; CPU/alloc thuần ASTER (R30-10) |
| **A3** | `EnvelopeBuildAndNoOpOutboxStore` | **477.57 ns** (458.73–483.43) | **418.31 ns** (399.05–563.96) | **672 B** → **672 B** | Chồng lấn; `NoOpOutboxStore.MarkPublished` (**không** phải chi phí DB) |
| **A4** | `NoiseFloor` | **0.02 ns** (0.003–0.05) | **0.03 ns** (0.00–0.09) | **0 B** → **0 B** | — |
| **A4** | `Baseline_StjDirect` | **235.58 ns** (230.25–243.71) | **316.08 ns** (237.24–348.70) | **232 B** → **232 B** | Đối chứng (`316/238/237/348/349 ns` phản ánh dao động host trên `rep1/4/5`) |
| **A4** | `Serialize_Small_Reflection` | **406.25 ns** (395.44–419.12) | **554.46 ns** (416.97–593.80) | **544 B** → **544 B** | Chồng lấn (alloc không đổi) |
| **A4** | `Serialize_Small_SourceGen` | **241.17 ns** (239.89–250.09) | **334.58 ns** (247.88–364.11) | **232 B** → **232 B** | Chồng lấn trước→sau; trong `@49211db` vẫn nhanh hơn `Small_Reflection` (không chồng) và giảm `-312 B` |
| **A4** | `Deserialize_Small_Reflection` | **914.91 ns** (881.04–1,009.55) | **1,211.88 ns** (925.16–1,235.13) | **1,168 B** → **1,168 B** | Chồng lấn |
| **A4** | `Deserialize_Small_SourceGen` | **981.46 ns** (932.97–1,026.18) | **1,244.54 ns** (996.63–1,290.53) | **1,168 B** → **1,168 B** | Chồng lấn (cả giữa reflection vs source-gen trong cùng đợt) |
| **A4** | `Serialize_Medium_Reflection` | **3,205.25 ns** (3,138.98–3,289.54) | **4,356.45 ns** (3,206.89–5,103.99) | **2,288 B** → **2,288 B** | Chồng lấn (alloc không đổi) |
| **A4** | `Serialize_Medium_SourceGen` | **2,012.46 ns** (1,982.28–2,060.12) | **2,809.12 ns** (2,060.87–3,398.39) | **1,976 B** → **1,976 B** | chậm hơn (khoảng không chồng, sát ngưỡng `2,060.87` vs `2,060.12 ns`; code serializer không đổi giữa hai commit ⇒ nhiều khả năng do dao động máy, xem đối chứng `Baseline_StjDirect`); alloc không đổi (`-312 B` vs reflection) |
| **A4** | `Deserialize_Medium_Reflection` | **9,185.44 ns** (8,837.31–9,669.03) | **11,902.50 ns** (9,230.02–12,185.45) | **8,832 B** → **8,832 B** | Chồng lấn |
| **A4** | `Deserialize_Medium_SourceGen` | **9,776.75 ns** (9,336.80–10,499.26) | **12,993.34 ns** (10,169.85–13,285.02) | **8,832 B** → **8,832 B** | Chồng lấn (cả giữa reflection vs source-gen trong cùng đợt) |

> *Ghi chú A4 (R30-12):* `A4AsterSerializerBenchmarks` kiểm chứng STJ reflection vs STJ source-gen (`A4JsonSerializerContext`) kèm đối chứng âm (type chưa đăng ký ném `NotSupportedException`/`InvalidOperationException`). Case `NewtonsoftJsonMessageSerializer` chưa được đưa vào lớp `A4AsterSerializerBenchmarks` trên nhánh này.

### 5.2. So sánh trong process trước / sau W5b: B1 (1 msg) & B2 (Messaging + Mediator 3 bước)

> **Cảnh báo so sánh (`ADR-030` R30-7, §2.6):** `B1` và `B2` đo **độ trễ đơn trong process** với `concurrency = 1`, **không** so với thông lượng broker `C1`/`C2`. Trong `B1` và `B2`, ASTER & MassTransit luôn **serialize/deserialize JSON** trên đường truyền trong RAM (`2` vòng JSON trong B2), trong khi Wolverine `LocalQueue` truyền thẳng **CLR object** (`0` vòng JSON). `B2` của MassTransit dùng **2 stack** (`UsingInMemory` bus + `IScopedMediator`).

| Suite | Framework | Method | Mean trước W5b (`d24af85`) | Mean sau W5b (`@49211db`) | Allocated trước → sau W5b | Idle alloc trước → sau (`B/ms`) | Kết luận (quy tắc `min–max` không chồng) |
|---|---|---|---:|---:|---:|---:|---|
| **B1** | **ASTER** | `NoiseFloor` | **12.12 ns** (11.51–12.64) | **13.08 ns** (12.25–14.14) | **0 B** → **0 B** | — | Chồng lấn |
| **B1** | **ASTER** | `PublishConsume_Default_Serialized` | **49,193.73 ns** (47,107.84–53,679.06) | **39,509.01 ns** (37,043.58–55,256.39) | **2,182 B** (2,180–2,184) → **1,594 B** (1,569–1,621) | 13.008 → 13.035 | Mean **CHỒNG** (49.2→39.5 µs) ⇒ không khẳng định nhanh hơn; **giảm alloc `-588 B` (~-26.9%, không chồng)** |
| **B1** | **ASTER** | `PublishConsume_ForceSerialize` *(control giống Default)* | **51,200.37 ns** (25,498.38–56,997.70) | **38,807.24 ns** (36,088.31–55,953.81) | **2,182 B** (2,128–2,184) → **1,589 B** (1,568–1,631) | 12.438 → 12.485 | Mean **CHỒNG** ⇒ không khẳng định nhanh hơn; **giảm alloc `-593 B` (~-27.2%, không chồng)** |
| **B1** | **MassTransit 8.5.12** | `NoiseFloor` | **12.48 ns** (11.93–12.96) | **12.82 ns** (12.09–15.58) | **0 B** → **0 B** | — | Chồng lấn |
| **B1** | **MassTransit 8.5.12** | `PublishConsume_Default_Serialized` | **152,023.77 ns** (141,217.98–160,929.78) | **143,944.42 ns** (138,845.10–162,495.26) | **16,440 B** (16,439–16,440) → **16,440 B** (16,392–16,440) | 0.052 → 0.052 | Chồng lấn (đối chứng giữ nguyên hành vi) |
| **B1** | **MassTransit 8.5.12** | `PublishConsume_ForceSerialize` *(control giống Default)* | **141,070.59 ns** (133,936.97–142,049.85) | **147,250.67 ns** (139,570.03–153,512.36) | **16,440 B** (16,440–16,440) → **16,440 B** (16,403–16,440) | 0.040 → 0.040 | Chồng lấn |
| **B1** | **WolverineFx 6.67.0** | `NoiseFloor` | **14.13 ns** (13.35–17.43) | **15.87 ns** (14.52–18.88) | **0 B** → **0 B** | — | Chồng lấn |
| **B1** | **WolverineFx 6.67.0** | `PublishConsume_Default_ClrPassThrough` *(0 JSON)* | **14,525.91 ns** (12,768.50–15,490.97) | **19,923.79 ns** (13,082.69–35,846.38) | **1,399 B** (1,396–1,408) → **1,396 B** (1,394–1,415) | 0.318 → 0.103 | Chồng lấn (nhanh hơn ASTER ở B1 vì 0 JSON) |
| **B1** | **WolverineFx 6.67.0** | `ForceSerialize` | `n/a` | `n/a` | `n/a` | — | *LocalQueue truyền CLR trực tiếp, không có cấu hình ép serialize* |
| **B2** | **ASTER** | `NoiseFloor` | **12.31 ns** (11.28–13.43) | **12.59 ns** (12.54–14.59) | **0 B** → **0 B** | — | Chồng lấn |
| **B2** | **ASTER** | `Workflow_ThreeStep` *(2 JSON round-trip)* | **83,175.68 ns** (81,307.12–91,596.59) | **70,942.99 ns** (67,136.65–73,940.82) | **4,448 B** (4,447–4,448) → **3,391 B** (3,328–3,392) | 0.064 → 0.087 | **NHANH HƠN (~14.7%) & giảm alloc `-1,057 B` (~-23.8%)** (cả Mean lẫn Alloc **không chồng**) |
| **B2** | **MassTransit 8.5.12** | `NoiseFloor` | **12.66 ns** (10.65–12.92) | **13.68 ns** (12.42–27.81) | **0 B** → **0 B** | — | Chồng lấn |
| **B2** | **MassTransit 8.5.12** | `Workflow_ThreeStep` *(2 stack, 2 JSON round-trip)* | **277,512.95 ns** (273,913.56–380,997.08) | **288,385.62 ns** (278,293.44–383,547.66) | **45,264 B** (45,264–46,408) → **45,208 B** (45,206–45,264) | 0.052 → 0.040 | Chồng lấn |
| **B2** | **WolverineFx 6.67.0** | `NoiseFloor` | **15.96 ns** (13.61–22.74) | **15.65 ns** (14.60–26.92) | **0 B** → **0 B** | — | Chồng lấn |
| **B2** | **WolverineFx 6.67.0** | `Workflow_ThreeStep` *(0 JSON round-trip)* | **58,285.04 ns** (57,257.88–68,837.29) | **57,824.97 ns** (54,745.66–91,355.88) | **3,451 B** (3,406–3,451) → **3,401 B** (3,391–3,444) | 0.104 → 0.072 | Chồng lấn (tại `@49211db`, **chồng** cả Mean lẫn Alloc với ASTER B2) |

> *Ghi chú cột `Idle alloc host (B/ms)`:* Giá trị là median của toàn bộ các dòng `idleAllocBytesPerMs` tương ứng trên tập log hợp lệ (`rep1` + `rep2r`..`rep5r` ở `@49211db`; `rep1`..`rep5` ở `d24af85`) làm tròn **round-half-even** 3 chữ số thập phân (vd. ở `@49211db`, `B1 ASTER Default_Serialized` có 10 dòng, điểm giữa `(13.006 + 13.064) / 2 = 13.035`, `A1` có 10 dòng cho `(12.995 + 13.026) / 2 = 13.0105 ⇒ 13.010`, hoặc ở `d24af85` `(13.000 + 13.017) / 2 = 13.0085 ⇒ 13.008`; `B2 Wolverine` ở `d24af85` là `0.104` và ở `@49211db` có 10 dòng cho điểm giữa `(0.040 + 0.103) / 2 = 0.0715 ⇒ 0.072`).

- **Kết luận B1/B2 (áp nghiêm quy tắc `min–max` không chồng):**
  - **ASTER trước → sau W5b (`ADR-034` InMemory):** Về **cấp phát**, W5b giảm rõ rệt ở tất cả các suite InMemory (`A1`: `2,176 → 1,572 B`, `A2 Single`: `1,692 → 1,140 B/msg`, `A2 Batch`: `1,797 → 1,166 B/msg`, `B1 Default`: `2,182 → 1,594 B`, `B2`: `4,448 → 3,391 B` — toàn bộ khoảng `min–max` **không chồng**). Về **tốc độ**, chỉ **`B2`** (`83.18 µs` → `70.94 µs`, `81.31–91.60` vs `67.14–73.94`) đạt khoảng **không chồng** để khẳng định **nhanh hơn**; còn `B1` (`49.19` → `39.51 µs`, `47.11–53.68` vs `37.04–55.26`), `A1` và `A2` tuy median giảm mạnh nhưng `min–max` **chồng** (do dao động host ở `rep1/4/5`) nên **không khẳng định nhanh hơn**.
  - **ASTER vs MassTransit 8.5.12 (`@49211db`):** Dù phải serialize/deserialize JSON, **ASTER vẫn nhanh hơn và cấp phát ít hơn MassTransit** với khoảng `min–max` không chồng ở cả `B1` (`39.51 µs / 1,594 B` vs `143.94 µs / 16,440 B`) lẫn `B2` (`70.94 µs / 3,391 B` vs `288.39 µs / 45,208 B`).
  - **ASTER vs WolverineFx 6.67.0 (`@49211db`):** Ở `B1`, Wolverine (`19.92 µs`, `13.08–35.85`, `1,396 B`) vẫn nhanh hơn và ít alloc hơn ASTER (`37.04–55.26 µs`, `1,569–1,621 B`) vì `LocalQueue` truyền thẳng CLR (`0` vòng JSON). Riêng ở `B2` tại `@49211db`, khoảng `min–max` của ASTER (`67.14–73.94 µs`, `3,328–3,392 B`) và Wolverine (`54.75–91.36 µs`, `3,391–3,444 B`) **chồng lấn** cả Mean lẫn Allocated ⇒ **không khẳng định khác biệt có ý nghĩa** trên đợt đo này.

### 5.3. Bảng khác biệt ngữ nghĩa Messaging (`ADR-030` R30-7, §2.4)

| Khía cạnh | ASTER (`InMemoryTransport` + `Aster.Mediator`) | MassTransit 8.5.12 (`UsingInMemory` + `IScopedMediator`) | WolverineFx 6.67.0 (`LocalQueue` `BufferedInMemory`) |
|---|---|---|---|
| **Serialize đường in-memory (Default)** | **Có** (`PublishConsume_Default_Serialized`) — luôn serialize JSON envelope (`application/json`) bằng `SystemTextJsonMessageSerializer` | **Có** (`PublishConsume_Default_Serialized`) — `UsingInMemory` luôn serialize envelope (`application/vnd.masstransit+json`) | **Không** (`PublishConsume_Default_ClrPassThrough`) — `LocalQueue` truyền trực tiếp instance CLR trong RAM (`SerializedDataIfAny` rỗng) |
| **Biến thể `ForceSerialize`** | Giống hệt Default (luôn serialize) | Giống hệt Default (`ConfigureJsonSerializerOptions` là config đồng nhất) | **`n/a`** — `LocalQueue` không có công tắc ép serialize |
| **Số vòng JSON trong B2** | **2 JSON round-trip** (bước 1 & 3 qua `InMemoryTransport`; bước 2 `Aster.Mediator.Send` truyền CLR) | **2 JSON round-trip** (bước 1 & 3 qua `UsingInMemory`; bước 2 `IScopedMediator` truyền CLR) | **0 JSON round-trip** (cả 3 bước truyền CLR trực tiếp trong RAM) |
| **Serializer mặc định** | `System.Text.Json` (`JsonSerializerDefaults.Web`, camelCase, allow-list `[AsterMessage]`) | `System.Text.Json` (MassTransit envelope wrapper) | `System.Text.Json` (khi chạy transport ngoài; bỏ qua trên `LocalQueue`) |
| **DI scope mỗi message** | **Có** — tạo `AsyncServiceScope` riêng cho từng message; B2 dùng `IMediator` `Scoped` + handler `Transient` | **Có** — tạo consume DI scope + `ConsumeContext` mỗi message; B2 dùng **2 stack** (`UsingInMemory` + `IScopedMediator`) | **Chỉ `MessageContext` (suy luận: không tạo `IServiceScope`)** khi handler chỉ phụ thuộc singleton (theo thiết kế codegen Wolverine) |
| **Cơ chế dispatch & codegen** | `InMemoryTransport` (Channel) + `MessagingRuntime`; bước 2 dùng `Aster.Mediator.SourceGenerator` | Green pipes đã compile của MassTransit + `CreateRequestClient` | Roslyn codegen runtime (`TypeLoadMode.Dynamic` + `WolverineFx.RuntimeCompilation`), làm nóng trong `[GlobalSetup]`; `DisableConventionalDiscovery()` |
| **Concurrency đặt tường minh (`= 1`)** | `e.ConcurrentMessageLimit = 1` | `cfg.ConcurrentMessageLimit = 1` & `e.ConcurrentMessageLimit = 1` | `MaximumParallelMessages(1)` trên từng queue & `AllLocalQueues` |
| **Retry mặc định & trong bench** | Mặc định `ExponentialBackoffRetryPolicy`; trong bench tắt (`MaxAttempts = 1`, xóa redelivery) | Mặc định không retry trên `UsingInMemory` nếu không bật `UseMessageRetry` | Có chính sách lỗi/retry mặc định; trong bench tắt (`OnAnyException().Discard()`) |
| **Topology & Persistence/Telemetry** | Đăng ký tường minh consumer/endpoint; tắt telemetry/logging/health check; không persistence | Đăng ký tường minh `ReceiveEndpoint` (không phải transport production); tắt OTel/health/logging | `DisableAllWolverineMessagePersistence()` (`NullMessageStore`), tắt durability agent/heartbeat/OTel, `NullLoggerFactory` |

---

## 6. Mediator & Framework Reference (Wolverine)

Số liệu đo ở commit `4daf346` (`DefaultJob`, không dùng `[IterationSetup]`, `.NET 10.0.12`).

### 6.1. `Aster.Benchmarks.Comparison` — Mediator (`ResolveOnce` & `ScopePerRequest`)

| Kịch bản | Method | Mean | Error (99.9% CI) | StdDev | Median | Ratio | Allocated |
|---|---|---:|---:|---:|---:|---:|---:|
| **ResolveOnce** | `Publish_TwoHandlers_AsterRuntime` | 63.34 ns | 1.320 ns | 3.591 ns | 63.92 ns | 0.97 | 48 B |
| **ResolveOnce** | `Publish_TwoHandlers_AsterGenerated` *(baseline)* | 65.18 ns | 1.331 ns | 2.628 ns | 65.44 ns | 1.00 | 48 B |
| **ResolveOnce** | `Publish_TwoHandlers_MediatR` | 176.39 ns | 3.567 ns | 8.883 ns | 175.37 ns | 2.71 | 440 B |
| **ResolveOnce** | `Publish_TwoHandlers_Mediator` (`3.0.2`) | 116.28 ns | 2.044 ns | 2.099 ns | 116.36 ns | 1.79 | 88 B |
| **ResolveOnce** | `Publish_TwoHandlers_MassTransit` (`8.5.12`) | 7,140.23 ns | 142.791 ns | 294.889 ns | 7,241.63 ns | 109.73 | 5,976 B |
| **ResolveOnce** | `Send_NoBehavior_AsterRuntime` | 73.01 ns | 1.496 ns | 3.584 ns | 73.82 ns | 0.98 | 168 B |
| **ResolveOnce** | `Send_NoBehavior_AsterGenerated` *(baseline)* | 74.67 ns | 1.541 ns | 3.810 ns | 74.60 ns | 1.00 | 168 B |
| **ResolveOnce** | `Send_NoBehavior_MediatR` | 98.67 ns | 2.001 ns | 3.658 ns | 99.53 ns | 1.32 | 200 B |
| **ResolveOnce** | `Send_NoBehavior_Mediator` (`3.0.2`) | 68.39 ns | 1.395 ns | 2.130 ns | 68.44 ns | 0.92 | 88 B |
| **ResolveOnce** | `Send_NoBehavior_MassTransit` (`8.5.12`) | 36,636.97 ns | 3,031.351 ns | 8,890.428 ns | 35,073.72 ns | 491.92 | 12,366 B |
| **ResolveOnce** | `Send_TwoBehaviors_AsterRuntime` | 115.12 ns | 2.230 ns | 5.300 ns | 113.45 ns | 1.07 | 400 B |
| **ResolveOnce** | `Send_TwoBehaviors_AsterGenerated` *(baseline)* | 107.41 ns | 1.416 ns | 1.324 ns | 107.32 ns | 1.00 | 400 B |
| **ResolveOnce** | `Send_TwoBehaviors_MediatR` | 147.57 ns | 2.000 ns | 1.773 ns | 147.69 ns | 1.37 | 584 B |
| **ResolveOnce** | `Send_TwoBehaviors_Mediator` (`3.0.2`) | 90.12 ns | 1.785 ns | 2.125 ns | 89.27 ns | 0.84 | 368 B |
| **ResolveOnce** | `Send_TwoBehaviors_MassTransit` (`8.5.12`) | 16,622.17 ns | 416.673 ns | 1,182.033 ns | 16,395.14 ns | 154.77 | 12,970 B |
| **ScopePerRequest** | `Publish_TwoHandlers_AsterRuntime` | 121.5 ns | 2.47 ns | 3.21 ns | 121.1 ns | 0.99 | 216 B |
| **ScopePerRequest** | `Publish_TwoHandlers_AsterGenerated` *(baseline)* | 122.4 ns | 2.47 ns | 3.62 ns | 121.5 ns | 1.00 | 216 B |
| **ScopePerRequest** | `Publish_TwoHandlers_MediatR` | 193.9 ns | 2.64 ns | 2.46 ns | 193.5 ns | 1.59 | 600 B |
| **ScopePerRequest** | `Publish_TwoHandlers_Mediator` (`3.0.2`) | 148.8 ns | 1.46 ns | 1.30 ns | 148.9 ns | 1.22 | 280 B |
| **ScopePerRequest** | `Publish_TwoHandlers_MassTransit` (`8.5.12`) | 2,962.7 ns | 57.67 ns | 78.94 ns | 2,929.6 ns | 24.22 | 5,000 B |
| **ScopePerRequest** | `Send_NoBehavior_AsterRuntime` | 133.1 ns | 1.01 ns | 0.84 ns | 133.2 ns | 0.96 | 408 B |
| **ScopePerRequest** | `Send_NoBehavior_AsterGenerated` *(baseline)* | 138.7 ns | 2.80 ns | 3.63 ns | 137.9 ns | 1.00 | 408 B |
| **ScopePerRequest** | `Send_NoBehavior_MediatR` | 152.7 ns | 1.42 ns | 1.11 ns | 152.5 ns | 1.10 | 432 B |
| **ScopePerRequest** | `Send_NoBehavior_Mediator` (`3.0.2`) | 115.9 ns | 1.33 ns | 1.11 ns | 116.3 ns | 0.84 | 256 B |
| **ScopePerRequest** | `Send_NoBehavior_MassTransit` (`8.5.12`) | 15,529.5 ns | 754.57 ns | 2,103.44 ns | 14,889.4 ns | 112.03 | 12,503 B |
| **ScopePerRequest** | `Send_TwoBehaviors_AsterRuntime` | 205.8 ns | 3.00 ns | 2.50 ns | 205.2 ns | 1.06 | 640 B |
| **ScopePerRequest** | `Send_TwoBehaviors_AsterGenerated` *(baseline)* | 193.3 ns | 1.43 ns | 1.27 ns | 193.4 ns | 1.00 | 640 B |
| **ScopePerRequest** | `Send_TwoBehaviors_MediatR` | 246.5 ns | 2.26 ns | 2.01 ns | 246.6 ns | 1.28 | 816 B |
| **ScopePerRequest** | `Send_TwoBehaviors_Mediator` (`3.0.2`) | 143.6 ns | 2.05 ns | 1.71 ns | 143.6 ns | 0.74 | 536 B |
| **ScopePerRequest** | `Send_TwoBehaviors_MassTransit` (`8.5.12`) | 23,111.6 ns | 786.88 ns | 2,059.14 ns | 22,612.1 ns | 119.56 | 13,126 B |

### 6.2. `Aster.Benchmarks.Comparison.Foundatio` (Assembly cô lập)

| Kịch bản | Method | Mean | Error (99.9% CI) | StdDev | Median | Ratio | Allocated |
|---|---|---:|---:|---:|---:|---:|---:|
| **ResolveOnce** | `Publish_TwoHandlers_AsterGenerated` | 43.22 ns | 0.897 ns | 1.422 ns | 42.83 ns | 1.00 | 48 B |
| **ResolveOnce** | `Publish_TwoHandlers_Foundatio` (`1.3.3`) | 72.35 ns | 0.830 ns | 0.693 ns | 72.35 ns | 1.68 | 48 B |
| **ResolveOnce** | `Send_NoBehavior_AsterGenerated` | 47.33 ns | 0.597 ns | 0.530 ns | 47.20 ns | 1.00 | 168 B |
| **ResolveOnce** | `Send_NoBehavior_Foundatio` (`1.3.3`) | 22.29 ns | 0.240 ns | 0.224 ns | 22.25 ns | 0.47 | 24 B |
| **ResolveOnce** | `Send_TwoBehaviors_AsterGenerated` | 110.94 ns | 2.267 ns | 3.970 ns | 111.30 ns | 1.00 | 400 B |
| **ResolveOnce** | `Send_TwoBehaviors_Foundatio` (`1.3.3`) | 112.04 ns | 1.446 ns | 1.353 ns | 111.58 ns | 1.01 | 304 B |
| **ScopePerRequest** | `Publish_TwoHandlers_AsterGenerated` | 126.3 ns | 2.19 ns | 1.94 ns | 125.9 ns | 1.00 | 216 B |
| **ScopePerRequest** | `Publish_TwoHandlers_Foundatio` (`1.3.3`) | 145.1 ns | 1.65 ns | 1.47 ns | 145.4 ns | 1.15 | 216 B |
| **ScopePerRequest** | `Send_NoBehavior_AsterGenerated` | 133.6 ns | 1.94 ns | 1.72 ns | 133.1 ns | 1.00 | 408 B |
| **ScopePerRequest** | `Send_NoBehavior_Foundatio` (`1.3.3`) | 103.8 ns | 0.86 ns | 0.77 ns | 104.0 ns | 0.78 | 192 B |
| **ScopePerRequest** | `Send_TwoBehaviors_AsterGenerated` | 217.1 ns | 7.59 ns | 21.53 ns | 211.1 ns | 1.01 | 640 B |
| **ScopePerRequest** | `Send_TwoBehaviors_Foundatio` (`1.3.3`) | 269.0 ns | 2.20 ns | 2.05 ns | 268.8 ns | 1.25 | 472 B |

### 6.3. Framework Reference (`Aster.Benchmarks.Frameworks` — WolverineFx 6.67.0, bảng tách riêng theo ADR-024 §2)

> Wolverine là full messaging & application framework (`IHost`, runtime Roslyn codegen, `MessageContext` nội bộ), **không** xếp hạng chung bảng với các thư viện mediator độc lập.

| Kịch bản | Method | Mean | Error (99.9% CI) | StdDev | Ratio | Allocated |
|---|---|---:|---:|---:|---:|---:|
| **ResolveOnce** | `ResolveOnce_Publish_TwoHandlers_AsterGenerated` | 64.30 ns | 1.103 ns | 0.921 ns | 1.00 | 48 B |
| **ResolveOnce** | `ResolveOnce_Publish_TwoHandlers_Wolverine` | 556.31 ns | 10.515 ns | 9.321 ns | 8.65 | 144 B |
| **ResolveOnce** | `ResolveOnce_Send_NoBehavior_AsterGenerated` | 48.78 ns | 1.013 ns | 1.827 ns | 1.00 | 168 B |
| **ResolveOnce** | `ResolveOnce_Send_NoBehavior_Wolverine` | 581.71 ns | 5.315 ns | 4.971 ns | 11.94 | 304 B |
| **ResolveOnce** | `ResolveOnce_Send_TwoBehaviors_AsterGenerated` | 128.08 ns | 2.581 ns | 3.862 ns | 1.00 | 400 B |
| **ResolveOnce** | `ResolveOnce_Send_TwoBehaviors_Wolverine` | 606.76 ns | 6.464 ns | 6.046 ns | 4.74 | 368 B |
| **ScopePerRequest** | `ScopePerRequest_Publish_TwoHandlers_AsterGenerated` | 156.92 ns | 1.970 ns | 1.843 ns | 1.00 | 216 B |
| **ScopePerRequest** | `ScopePerRequest_Publish_TwoHandlers_Wolverine` | 929.66 ns | 9.909 ns | 9.269 ns | 5.93 | 824 B |
| **ScopePerRequest** | `ScopePerRequest_Send_NoBehavior_AsterGenerated` | 160.74 ns | 1.922 ns | 1.798 ns | 1.00 | 408 B |
| **ScopePerRequest** | `ScopePerRequest_Send_NoBehavior_Wolverine` | 1,220.93 ns | 22.812 ns | 21.339 ns | 7.60 | 1,056 B |
| **ScopePerRequest** | `ScopePerRequest_Send_TwoBehaviors_AsterGenerated` | 240.97 ns | 4.688 ns | 4.385 ns | 1.00 | 640 B |
| **ScopePerRequest** | `ScopePerRequest_Send_TwoBehaviors_Wolverine` | 1,310.28 ns | 16.794 ns | 15.709 ns | 5.44 | 1,120 B |

- **Diễn giải Mediator & Framework Reference (chỉ xét khoảng `Mean ± Error` không chồng):**
  - **ASTER vs MediatR `12.5.0` & MassTransit Mediator `8.5.12`:** `AsterGenerated` (và `AsterRuntime`) **nhanh hơn và cấp phát ít hơn** ở tất cả 6 tổ hợp (`ResolveOnce` và `ScopePerRequest`).
  - **ASTER vs `Mediator 3.0.2`:** `AsterGenerated` **nhanh hơn và ít alloc hơn** ở `Publish_TwoHandlers` (`65.18 ns / 48 B` vs `116.28 ns / 88 B`; `ScopePerRequest` `122.4 ns / 216 B` vs `148.8 ns / 280 B`), trong khi `Mediator 3.0.2` (trả `ValueTask`) **nhanh hơn và ít alloc hơn** ở `Send_NoBehavior` (`68.39 ns / 88 B` vs `74.67 ns / 168 B`) và `Send_TwoBehaviors` (`90.12 ns / 368 B` vs `107.41 ns / 400 B`).
  - **ASTER vs `Foundatio.Mediator 1.3.3`:** `AsterGenerated` **nhanh hơn** ở `Publish_TwoHandlers` (`43.22` vs `72.35 ns`; `126.3` vs `145.1 ns`) và `ScopePerRequest Send_TwoBehaviors` (`217.1` vs `269.0 ns`). `Foundatio` **nhanh hơn và ít alloc hơn** ở `Send_NoBehavior` (`22.29 ns / 24 B` vs `47.33 ns / 168 B` nhờ `[InterceptsLocation]` + `ValueTask`). Ở `ResolveOnce Send_TwoBehaviors`, hai khoảng chồng lấn (`110.94 ± 2.267` vs `112.04 ± 1.446 ns`) ⇒ **không khác biệt có ý nghĩa**.
  - **ASTER vs `WolverineFx 6.67.0` (Framework Reference):** `AsterGenerated` nhanh hơn ~`4.7–11.9×` qua `IMessageBus.InvokeAsync` vì ASTER dispatch trực tiếp in-process trong khi Wolverine đi qua `IHost` + `MessageContext`.

### 6.4. Bảng khác biệt ngữ nghĩa Mediator (`ADR-024 §6`, `tech-design-p10 §2.2`)

| Thư viện | `ExecutionContext` (`Task`/`ValueTask`) | Scope nội bộ | Validate lúc khởi động | Cơ chế đăng ký | Mô hình Behavior |
|---|---|---|---|---|---|
| **ASTER (Runtime)** | `Task` / `Task<T>` (`async` cô lập `AsyncLocal`) | Dùng scope của caller; mediator/handler/behavior `Transient` | Eager: chặn trùng handler và open behavior không bind được | Reflection assembly scan (`UseGeneratedRegistrations = false`) | `IPipelineBehavior<TRequest, TResponse>` bọc `next()` |
| **ASTER (Generated)** | `Task` / `Task<T>` (`async` cô lập `AsyncLocal`) | Dùng scope của caller; mediator/handler/behavior `Transient` | Eager: chặn trùng handler và open behavior không bind được | Module sinh compile-time (`AsterGeneratedMediatorModuleAttribute`) | `IPipelineBehavior<TRequest, TResponse>` bọc `next()` |
| **MediatR 12.5.0** | `Task` / `Task<T>` | Dùng scope của caller; `Transient` | Lazy lúc resolve; handler trùng ghi đè theo thứ tự | Reflection scan + open-generic DI | `IPipelineBehavior<TRequest, TResponse>` bọc `next(ct)` |
| **Mediator 3.0.2** | `ValueTask` / `ValueTask<T>` | Dùng scope của caller; `Transient` | Diagnostic Roslyn compile-time | Roslyn Source Generator compile-time | `IPipelineBehavior<TMessage, TResponse>` (`ValueTask`) |
| **MassTransit Mediator 8.5.12** | `Task` qua async consume pipe | Tự tạo consume scope & `ConsumeContext`; consumer/filter `Scoped`, `IMediator` `Singleton` / `IScopedMediator` `Scoped` | Dựng consume pipe topology lúc startup | `AddConsumer<T>` + compile expression pipe | `IFilter<ConsumeContext<T>>` (`UseConsumeFilter`) |
| **Foundatio.Mediator 1.3.3** | `ValueTask` / `ValueTask<T>` | Dùng scope của caller (`Handler`/`Middleware`/`Mediator` = `Transient`) | Diagnostic Roslyn + frozen `HandlerRegistry` | Roslyn SG (`*Handler`) + `[InterceptsLocation]` tại call site | Middleware SG (`[Middleware]`, `ExecuteAsync`); phát mặc định `ActivitySource` |
| **WolverineFx 6.67.0** | `Task` / `Task<T>` (`IMessageBus.InvokeAsync`) | Full `IHost`; tự tạo `MessageContext` mỗi lời gọi | Validate discovery & compile handler chain | Runtime Roslyn codegen (`TypeLoadMode.Dynamic` + `RuntimeCompilation`) | Middleware quy ước compile runtime (`[Middleware]` `Before()` inline) |

---

## 7. Object Mapping (`Aster.Benchmarks.Comparison`, 7 kịch bản)

Số liệu đo ở commit `4daf346` (`DefaultJob`, `.NET 10.0.12`).

### 7.1. Ma trận độ phủ kịch bản Mapping (`Mapping coverage matrix`)

Toàn bộ 7 kịch bản đều vượt qua kiểm tra JSON parity ở `[GlobalSetup]` cho tất cả thư viện; **không có ô `n/a`**.

| Kịch bản | `AsterRuntime` | `AsterInline` | `AsterGenerated` / `Direct` | `AutoMapper 14.0.0` | `Mapperly 4.3.1` | `Mapster 10.0.14` | `Mapster.Tool` | `HandWritten` |
|---|---|---|---|---|---|---|---|---|
| **Flat10** (`MappingFlatComparisonBenchmarks`) | ✓ | — *(không áp dụng)* | ✓ | ✓ | ✓ | ✓ *(tắt flatten)* | ✓ | baseline |
| **Nested3 + List10** (`MappingNestedComparisonBenchmarks`) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ *(tắt flatten)* | ✓ | baseline |
| **Collection1000** (`MappingCollection1000Benchmarks`) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | baseline |
| **Wide50** (`MappingWide50Benchmarks`) | ✓ | — | ✓ | ✓ | ✓ | ✓ | ✓ | baseline |
| **RecordCtor** (`MappingRecordCtorBenchmarks`) | ✓ | — | ✓ | ✓ | ✓ | ✓ *(dùng `MapToConstructor(true)`)* | ✓ | baseline |
| **IntoExisting** (`MappingIntoExistingBenchmarks`) | ✓ | — | ✓ | ✓ | ✓ | ✓ | ✓ | baseline |
| **NullableEnum** (`MappingNullableEnumBenchmarks`) | ✓ | — | ✓ | ✓ | ✓ | ✓ *(`EnumMappingStrategy.ByName`)* | ✓ | baseline |

### 7.2. Kết quả chi tiết 7 kịch bản Mapping

| Kịch bản | Method | Mean | Error (99.9% CI) | StdDev | Median | Ratio | Allocated |
|---|---|---:|---:|---:|---:|---:|---:|
| **Flat10** | `AsterRuntime` | 20.815 ns | 0.4592 ns | 0.5104 ns | 20.845 ns | 1.05 | 104 B |
| **Flat10** | `AsterGenerated` | 18.433 ns | 0.4251 ns | 0.3976 ns | 18.478 ns | 0.93 | 104 B |
| **Flat10** | `AsterGeneratedDirect` | 9.813 ns | 0.3230 ns | 0.9371 ns | 9.664 ns | 0.49 | 104 B |
| **Flat10** | `AutoMapper` | 37.269 ns | 0.6952 ns | 0.5805 ns | 37.374 ns | 1.87 | 104 B |
| **Flat10** | `Mapperly` | 16.436 ns | 1.7970 ns | 5.2984 ns | 13.291 ns | 0.83 | 104 B |
| **Flat10** | `Mapster` | 35.784 ns | 0.7970 ns | 1.7326 ns | 35.467 ns | 1.80 | 104 B |
| **Flat10** | `MapsterGenerated` | 15.901 ns | 2.1106 ns | 6.2231 ns | 17.865 ns | 0.80 | 104 B |
| **Flat10** | `HandWritten` *(baseline)* | 19.908 ns | 0.4701 ns | 0.5773 ns | 20.062 ns | 1.00 | 104 B |
| **Nested3+List10** | `AsterRuntime` | 308.6 ns | 7.84 ns | 22.73 ns | 301.8 ns | 1.89 | 928 B |
| **Nested3+List10** | `AsterInline` | 285.6 ns | 5.76 ns | 16.81 ns | 282.9 ns | 1.75 | 928 B |
| **Nested3+List10** | `AsterGenerated` | 233.4 ns | 6.56 ns | 19.34 ns | 230.8 ns | 1.43 | 928 B |
| **Nested3+List10** | `AsterGeneratedDirect` | 252.6 ns | 5.12 ns | 13.92 ns | 250.4 ns | 1.55 | 928 B |
| **Nested3+List10** | `AutoMapper` | 396.3 ns | 10.01 ns | 29.19 ns | 393.7 ns | 2.43 | 1,144 B |
| **Nested3+List10** | `Mapperly` | 203.1 ns | 10.85 ns | 31.98 ns | 200.9 ns | 1.25 | 928 B |
| **Nested3+List10** | `Mapster` | 290.3 ns | 29.39 ns | 86.66 ns | 291.8 ns | 1.78 | 1,144 B |
| **Nested3+List10** | `MapsterGenerated` | 221.4 ns | 12.19 ns | 34.97 ns | 235.9 ns | 1.36 | 1,144 B |
| **Nested3+List10** | `HandWritten` *(baseline)* | 163.1 ns | 2.70 ns | 2.53 ns | 163.8 ns | 1.00 | 928 B |
| **Collection1000** | `AsterRuntime` | 16.542 μs | 0.3293 μs | 0.9126 μs | 16.411 μs | 2.31 | 70.42 KB (`72,112 B`) |
| **Collection1000** | `AsterInline` | 11.963 μs | 0.2386 μs | 0.5483 μs | 11.925 μs | 1.67 | 70.42 KB (`72,112 B`) |
| **Collection1000** | `AsterGenerated` | 7.865 μs | 0.1558 μs | 0.4239 μs | 7.797 μs | 1.10 | 70.42 KB (`72,112 B`) |
| **Collection1000** | `AsterGeneratedDirect` | 7.972 μs | 0.1583 μs | 0.4142 μs | 7.891 μs | 1.11 | 70.42 KB (`72,112 B`) |
| **Collection1000** | `AutoMapper` | 10.764 μs | 0.2253 μs | 0.6572 μs | 10.762 μs | 1.50 | 78.77 KB (`80,656 B`) |
| **Collection1000** | `Mapperly` | 9.971 μs | 1.0569 μs | 3.1164 μs | 8.908 μs | 1.39 | 70.42 KB (`72,112 B`) |
| **Collection1000** | `Mapster` | 7.662 μs | 0.1519 μs | 0.3459 μs | 7.612 μs | 1.07 | 70.42 KB (`72,112 B`) |
| **Collection1000** | `MapsterGenerated` | 9.905 μs | 1.0376 μs | 3.0594 μs | 7.977 μs | 1.38 | 70.42 KB (`72,112 B`) |
| **Collection1000** | `HandWritten` *(baseline)* | 7.162 μs | 0.1333 μs | 0.2631 μs | 7.079 μs | 1.00 | 70.42 KB (`72,112 B`) |
| **Wide50** | `AsterRuntime` | 86.96 ns | 2.604 ns | 7.638 ns | 88.557 ns | 1.03 | 448 B |
| **Wide50** | `AsterGenerated` | 81.19 ns | 3.382 ns | 9.973 ns | 80.814 ns | 0.96 | 448 B |
| **Wide50** | `AsterGeneratedDirect` | 62.96 ns | 2.596 ns | 7.613 ns | 61.553 ns | 0.75 | 448 B |
| **Wide50** | `AutoMapper` | 121.27 ns | 4.516 ns | 13.316 ns | 121.449 ns | 1.44 | 448 B |
| **Wide50** | `Mapperly` | 69.38 ns | 2.596 ns | 7.654 ns | 69.820 ns | 0.82 | 448 B |
| **Wide50** | `Mapster` | 91.69 ns | 1.851 ns | 3.863 ns | 90.947 ns | 1.09 | 448 B |
| **Wide50** | `MapsterGenerated` | 72.48 ns | 1.353 ns | 2.106 ns | 72.641 ns | 0.86 | 448 B |
| **Wide50** | `HandWritten` *(baseline)* | 84.44 ns | 1.622 ns | 2.165 ns | 83.984 ns | 1.00 | 448 B |
| **RecordCtor** | `AsterRuntime` | 27.00 ns | 0.629 ns | 1.470 ns | 27.039 ns | 1.55 | 80 B |
| **RecordCtor** | `AsterGenerated` | 26.85 ns | 0.615 ns | 0.684 ns | 26.658 ns | 1.54 | 80 B |
| **RecordCtor** | `AsterGeneratedDirect` | 12.01 ns | 0.311 ns | 0.536 ns | 12.036 ns | 0.69 | 80 B |
| **RecordCtor** | `AutoMapper` | 74.30 ns | 1.514 ns | 1.744 ns | 73.981 ns | 4.27 | 80 B |
| **RecordCtor** | `Mapperly` | 12.32 ns | 0.223 ns | 0.186 ns | 12.341 ns | 0.71 | 80 B |
| **RecordCtor** | `Mapster` | 29.87 ns | 0.528 ns | 0.468 ns | 29.901 ns | 1.72 | 80 B |
| **RecordCtor** | `MapsterGenerated` | 14.02 ns | 0.362 ns | 0.402 ns | 14.120 ns | 0.81 | 80 B |
| **RecordCtor** | `HandWritten` *(baseline)* | 17.51 ns | 0.457 ns | 1.312 ns | 17.637 ns | 1.01 | 80 B |
| **IntoExisting** | `AsterRuntime` | 22.368 ns | 0.2996 ns | 0.2501 ns | 22.394 ns | 1.82 | 0 B |
| **IntoExisting** | `AsterGenerated` | 23.604 ns | 0.8336 ns | 2.4050 ns | 23.591 ns | 1.92 | 0 B |
| **IntoExisting** | `AsterGeneratedDirect` | 9.102 ns | 0.2700 ns | 0.5201 ns | 8.969 ns | 0.74 | 0 B |
| **IntoExisting** | `AutoMapper` | 59.879 ns | 1.2704 ns | 1.4630 ns | 60.233 ns | 4.88 | 0 B |
| **IntoExisting** | `Mapperly` | 12.981 ns | 0.2929 ns | 0.2740 ns | 13.007 ns | 1.06 | 0 B |
| **IntoExisting** | `Mapster` | 25.827 ns | 0.4436 ns | 0.3933 ns | 25.863 ns | 2.10 | 0 B |
| **IntoExisting** | `MapsterGenerated` | 11.587 ns | 0.3247 ns | 0.5335 ns | 11.485 ns | 0.94 | 0 B |
| **IntoExisting** | `HandWritten` *(baseline)* | 12.334 ns | 0.3331 ns | 0.7451 ns | 12.458 ns | 1.00 | 0 B |
| **NullableEnum** | `AsterRuntime` | 38.95 ns | 0.780 ns | 0.730 ns | 38.855 ns | 1.75 | 96 B |
| **NullableEnum** | `AsterGenerated` | 32.64 ns | 0.718 ns | 0.983 ns | 32.536 ns | 1.47 | 96 B |
| **NullableEnum** | `AsterGeneratedDirect` | 19.70 ns | 0.478 ns | 0.862 ns | 19.837 ns | 0.88 | 96 B |
| **NullableEnum** | `AutoMapper` | 188.61 ns | 2.334 ns | 2.183 ns | 188.727 ns | 8.47 | 168 B |
| **NullableEnum** | `Mapperly` | 20.21 ns | 0.485 ns | 0.519 ns | 20.357 ns | 0.91 | 96 B |
| **NullableEnum** | `Mapster` | 319.60 ns | 6.312 ns | 5.904 ns | 320.739 ns | 14.35 | 744 B |
| **NullableEnum** | `MapsterGenerated` | 301.25 ns | 2.417 ns | 2.142 ns | 301.567 ns | 13.53 | 744 B |
| **NullableEnum** | `HandWritten` *(baseline)* | 22.28 ns | 0.450 ns | 0.421 ns | 22.311 ns | 1.00 | 96 B |

### 7.3. Bảng khác biệt ngữ nghĩa Mapping (`ADR-024`, `report-p6.md`)

| Khía cạnh | ASTER Mapping | AutoMapper 14.0.0 | Riok.Mapperly 4.3.1 | Mapster / Mapster.Tool 10.0.14 |
|---|---|---|---|---|
| **Validate lúc startup / compile** | Eager lúc `BuildMapper()`: bắt thiếu member đích, ép kiểu mất dữ liệu, enum không đủ; SG kiểm tra compile-time | Runtime `AssertConfigurationIsValid()` (`MemberList.Destination`); mặc định tự flatten | Roslyn generator compile-time (`RMG*` diagnostics) | Runtime compile qua `TypeAdapterConfig.Compile()`; `Mapster.Tool` sinh C# qua tool ngoài |
| **Chống vòng lặp & độ sâu** | `MaxDepth` (mặc định 64) + kiểm tra stack (`MappingException`); SG xác minh structural fingerprint `v2` | Tùy chọn `MaxDepth` (bật reference tracking); không có fingerprint | Không có `MaxDepth` runtime hay interface `IMapper` tích hợp | Tùy chọn `MaxDepth` / reference tracking trên `TypeAdapterConfig` |
| **Khớp tên & Enum** | Khớp chính xác trước, sau đó ASCII case-fold (`A-Z`/`a-z`); enum theo tên nếu cấu hình / SG | Quy ước reflection + flattening, không phân biệt hoa thường | Khớp property compile-time (`EnumMappingStrategy.ByName`) | Mặc định có flattening (đã tắt trong bench bằng `DisableFlattening`); đặt `EnumMappingStrategy.ByName` |

- **Điểm nổi bật Mapping:**
  - `AsterGeneratedDirect` (gọi thẳng `static partial`) đạt tốc độ nhanh nhất ở `Flat10` (`9.813 ns`), `Wide50` (`62.96 ns`), `IntoExisting` (`9.102 ns`, `0 B` alloc), `RecordCtor` (`12.01 ns`, ngang `Mapperly` `12.32 ns` — khoảng chồng lấn), và `NullableEnum` (`19.70 ns`, ngang `Mapperly` `20.21 ns` — khoảng chồng lấn).
  - Trong `NullableEnum`, `ASTER` (`19.70–38.95 ns`, `96 B`) **nhanh hơn và ít alloc hơn rất nhiều** so với `AutoMapper` (`188.61 ns`, `168 B`) và `Mapster` / `MapsterGenerated` (`319.60` / `301.25 ns`, `744 B`).

---

## 8. Cold Start (`Aster.Benchmarks.ColdStart`, 20 lần chạy mỗi case)

Đo ở commit `4daf346`, mỗi lần một process `dotnet` mới (không dùng ReadyToRun, `DOTNET_TieredPGO` mặc định). Wolverine tính cả thời gian `IHost` khởi động và compile Roslyn runtime nên xếp nhóm Framework Reference.

| Nhóm | Case | Runs | FirstResult Median (ms) | FirstResult P90 (ms) | FirstResult Min (ms) | ProcessStart Median (ms) | Alloc Median (B) |
|---|---|---:|---:|---:|---:|---:|---:|
| **Mapping** | `mapping.aster-generated` | 20 (OK) | 50.600 | 52.631 | 47.176 | 121.279 | 54,672 |
| **Mapping** | `mapping.aster-runtime` | 20 (OK) | 87.100 | 88.489 | 49.207 | 154.115 | 123,008 |
| **Mapping** | `mapping.automapper` | 20 (OK) | 132.253 | 137.446 | 100.115 | 200.669 | 415,088 |
| **Mapping** | `mapping.handwritten` | 20 (OK) | 14.032 | 14.695 | 13.027 | 83.654 | 600 |
| **Mapping** | `mapping.mapperly` | 20 (OK) | 13.681 | 14.117 | 7.357 | 81.278 | 624 |
| **Mapping** | `mapping.mapster` | 20 (OK) | 122.544 | 127.091 | 116.950 | 191.099 | 860,408 |
| **Mapping** | `mapping.mapster-tool` | 20 (OK) | 13.863 | 14.657 | 13.232 | 82.877 | 624 |
| **Mediator** | `mediator.aster-generated` | 20 (OK) | 67.399 | 92.859 | 60.276 | 137.260 | 35,976 |
| **Mediator** | `mediator.aster-runtime` | 20 (OK) | 58.385 | 80.554 | 57.216 | 126.679 | 56,096 |
| **Mediator** | `mediator.foundatio` | 20 (OK) | 84.823 | 86.791 | 80.895 | 151.693 | 250,752 |
| **Mediator** | `mediator.martinothamar` | 20 (OK) | 52.187 | 53.054 | 50.248 | 119.461 | 37,880 |
| **Mediator** | `mediator.masstransit` | 20 (OK) | 388.510 | 393.617 | 329.212 | 455.899 | 684,856 |
| **Mediator** | `mediator.mediatr` | 20 (OK) | 62.237 | 74.321 | 35.480 | 130.351 | 269,568 |
| **Framework** | `mediator.wolverine` *(IHost + dynamic Roslyn codegen)* | 20 (OK) | 2,328.762 | 2,357.290 | 2,243.767 | 2,393.901 | 15,370,060 |

- **Nhận xét Cold Start:**
  - `mapping.aster-generated` giảm thời gian khởi động mapping từ `87.100 ms` (`123,008 B`) của `aster-runtime` xuống `50.600 ms` (`54,672 B`), nhanh hơn `AutoMapper` (`132.253 ms`, `415,088 B`) và `Mapster` runtime (`122.544 ms`, `860,408 B`). Các bộ sinh hàm tĩnh trực tiếp không qua `IMapper` (`mapperly`, `mapster-tool`, `handwritten`) đạt `~13.7–14.0 ms` (~`600–624 B`).
  - `mediator.aster-generated` cấp phát ít nhất trong nhóm DI mediator (`35,976 B` vs `37,880 B` của `Mediator 3.0.2`, `269,568 B` của `MediatR`, `684,856 B` của `MassTransit`).

---

## 9. Lỗi tìm ra nhờ đo (W4–W5)

1. **Nghẽn cổ chai Kafka Consumer (`ADR-032`):**
   - *Hiện tượng khi đo:* Ở `4daf346`, `kafka.publish` (batch) đạt ~35.1k msg/s (20k), nhưng `kafka.e2e` chỉ đạt **57.0 msg/s** (20k single; `p99 = 305.66 s`, CPU client 0.2%) và `52.9 msg/s` (20k batch, trước sửa consumer).
   - *Nguyên nhân gốc:* `PartitionWorker` chỉ giữ 1 slot in-flight + 1 slot `_queuedItem` nên liên tục gọi `Pause` + `_seekAction` làm `librdkafka` xả sạch bộ đệm prefetch; lệnh `Resume` đẩy vào `_pollCommands` phải chờ hết `PollTimeout = 50 ms`; tranh chấp `_concurrencyGate` cũng gây `Pause`/`Resume` theo từng message.
   - *Khắc phục & kết quả:* Đổi sang hàng đợi FIFO giới hạn theo partition (`PartitionQueueCapacity = 256`), hysteresis high/low-water (`256`/`128`), `Pause` đồng bộ trên poll thread + `ReconcilePause` hội tụ, gọi `Pause`/`Resume` trực tiếp trên handle `librdkafka` và bỏ `Seek` khỏi đường chạy bình thường. Kết quả đo cuối ở `d24af85` (100k): **`39,765.1 msg/s`** (`p50 = 35.90 ms`, `p99 = 82.05 ms`, `0` mất / `0` trùng).
2. **MongoDB Outbox claim index `ix_claim` gây quét `O(N²/batch)` (`ADR-033`):**
   - *Hiện tượng khi đo:* `outbox.mongodb.rabbitmq` 100k timeout ở `600s` (cả ở `C=1` lẫn `C=8`).
   - *Nguyên nhân gốc:* Index cũ `ix_claim = { status: 1, nextAttemptAtUtc: 1, createdAtUtc: 1 }` đặt điều kiện bất đẳng thức `status < 2` ở đầu khóa khiến MongoDB không thể duyệt theo thứ tự sort. `explain("executionStats")` trên 20k doc (nguồn: `.factory/tasks/w5-mongo-claim-finish/handoff.md` và test `MongoClaimExplainTests` trong `tests/Integration/MongoDb/Aster.Messaging.Persistence.MongoDb.IntegrationTests/MongoClaimExplainTests.cs`, kèm `ADR-033`) xác nhận có bước `SORT` trong RAM, phải quét `19,901` keys / `19,900` docs chỉ cho 1 batch 100 (`50 ms`).
   - *Khắc phục & kết quả:* Thay bằng `ix_claim_v2 = { nextAttemptAtUtc: 1, createdAtUtc: 1, transportName: 1, _id: 1 }` (`partialFilterExpression: { status: { $lt: 2 } }`), giữ nguyên `$expr: { $lte: ["$nextAttemptAtUtc", "$$NOW"] }`. Kết quả `MongoClaimExplainTests` (trích lại trong `.factory/tasks/w5-mongo-claim-finish/handoff.md`) xác nhận `explain` giảm còn `100` keys / `100` docs (`0` `SORT`, `executionTimeMillis = 0`). `outbox.mongodb.rabbitmq` 100k đạt **`929.5 msg/s`** tại `aefdc07` và **`1,035.4 msg/s`** tại `d24af85` (`0` mất / `0` trùng).
3. **Nhiễu warmup TieredPGO khi gắn `InvocationCount` cố định cho A3/A4 (`ADR-030` §R2, `R10-25`):**
   - *Hiện tượng khi đo:* Với op đồng bộ dưới 1 µs (`A3`, `A4`), gắn `[InvocationCount]` cố định làm mỗi iteration chỉ kéo dài vài ms, Tiered JIT / PGO không kịp promote dẫn tới hai cụm số đo và `StdDev` 50–80%.
   - *Khắc phục & kết quả:* Gỡ `[InvocationCount]` và `[IterationCleanup]` khỏi `A3` và `A4` để BDN tự điều chỉnh số lần gọi (`MessagingParity` cưỡng chế quy tắc này). `Serialize_Small_SourceGen` ổn định ở **`241.17 ns`** (`239.89–250.09 ns`) tại `d24af85`, bám sát `Baseline_StjDirect` (`235.58 ns`).
4. **Outbox native-batch chunking `min(C, MaxItems)` bóp nghẹt `outbox.sqlserver.kafka` & các outbox drain (`ADR-034`):**
   - *Hiện tượng khi đo:* Ở `d24af85`, `outbox.sqlserver.kafka` 100k timeout ở `1,801.06 s` (chỉ nhận `23,800/100k` cùng seed `190.56 s` do host contention), và trên máy rảnh chạy 100k vẫn chỉ đạt `438.3 msg/s` (`228.16 s` drain; bản `ASTER_LOAD_NO_CONSUMER=1` cũng đạt `412.7 msg/s`), trong khi `kafka.e2e` đạt `39.8k msg/s`.
   - *Nguyên nhân gốc:* `OutboxDispatcher.RunNativeBatchTransportAsync` đặt `chunkLimit = Math.Min(ctx.Concurrency, TransportBatch.MaxItems)`. Với `C=8` và `BatchSize=100`, mỗi lần claim 100 item bị băm thành **13 chunk tuần tự `<= 8` item**, mỗi chunk chịu một vòng `linger.ms=5` + ack (~`15.6 ms` trên Kafka ⇒ `publish` tốn trung bình `203.5 ms`, chiếm **89.2%** thời gian pass).
   - *Khắc phục & kết quả:* Đổi `chunkLimit = TransportBatch.MaxItems` (`1000`), giữ chỗ `Math.Min(chunk.Count, ctx.Concurrency)` permit trên `InFlightPermits` (không deadlock khi `chunk > C`), giữ thứ tự claim trong chunk và tracking `failedKeys` (`R10-1`). Kết quả đo cuối `@49211db` (100k ×3): `outbox.sqlserver.kafka` đạt **`2,237.5 msg/s`** (`2,169.8–2,332.8`), `outbox.sqlserver.rabbitmq` tăng `1,093.7 → 1,970.9 msg/s`, `outbox.postgresql.rabbitmq` tăng `1,083.1 → 2,475.9 msg/s`, `outbox.mongodb.rabbitmq` tăng `1,035.4 → 2,249.1 msg/s` (`0` trùng / `0` thiếu).
5. **Bug P1 trong `MiddlewareRunner` khi tối ưu đường nóng `InMemoryTransport` (`ADR-034` InMemory):**
   - *Hiện tượng / phát hiện:* Trong quá trình tối ưu `InMemoryTransport` + `MessagingRuntime` (`w5-inmemory-perf`), `MiddlewareRunner` ban đầu dùng chung trường `_index` cho chuỗi middleware; nếu một middleware gọi `next()` lần thứ hai (như middleware retry/fallback), `_index` trượt vượt biên gây `IndexOutOfRangeException` hoặc bỏ qua các middleware phía sau (gồm cả Inbox).
   - *Khắc phục & kết quả:* Đổi sang mảng delegate theo từng bước (mỗi bước nắm chỉ số kế tiếp độc lập) kèm test hồi quy. Cấp phát `InMemory` giảm rõ rệt ở cả `A1` (`2,176 → 1,572 B`), `A2` (`1,797 → 1,166 B/msg` batch), `B1` (`2,182 → 1,594 B`) và `B2` giảm cả latency lẫn alloc (`83.18 → 70.94 µs`, `4,448 → 3,391 B`).
6. **Ack đơn RabbitMQ & hai bug P1 khi thiết kế `ChannelAckBatcher` (`ADR-035`):**
   - *Hiện tượng khi đo:* Ở `4daf346`, `rabbitmq.publish` đạt `36.0k msg/s` nhưng `rabbitmq.e2e` chỉ đạt `10,020.3 msg/s` (`p50 = 4.66 s`) do mỗi message giữ `_channelOpGate` chờ `BasicAckAsync(..., multiple: false)` tuần tự, `PrefetchCount` mặc định thấp (`Math.Max(16, concurrency)`), và cấp phát thừa trong `RabbitMqEnvelopeMapper`.
   - *Lỗi P1 phát hiện khi review (`ChannelAckBatcher`):* (P1-A) sau `ChannelShutdown` nếu nhảy watermark tới `_maxSeenTag` có thể ack nhầm tag đang chạy hoặc gây lỗi `406 PRECONDITION_FAILED` trên broker; (P1-B) một message chậm/đang retry làm kẹt watermark gây đứng toàn bộ consumer (head-of-line blocking).
   - *Khắc phục & kết quả:* Thêm `ChannelAckBatcher` (ring buffer, mặc định `ConsumerAckBatchSize = 32`, `ConsumerAckFlushInterval = 5 ms`), nâng prefetch mặc định lên `Math.Clamp(Math.Max(64, concurrency * 4), 1, ushort.MaxValue)`, tách trạng thái `AckedIndividually` khi mở kẹt (tuyệt đối không dùng làm `N` của `multiple: true`), chuyển vĩnh viễn sang ack đơn trên kênh đã `OnChannelShutdown`, cập nhật fake broker trả `406` khi settle trùng/lạ và kiểm thử IT kill-connection (`0` mất / `0` 406). Tại `@49211db`, `rabbitmq.e2e` tăng lên **`11,607.1 msg/s`** (`+15.8%`, khoảng không chồng), nhưng `p50 ~4.07 s` cho thấy vẫn còn nghẽn phía consume (xem Còn mở).
7. **Flaky pre-existing trong test `OutboxDispatcher` trên SQL Server (`R10-26`):**
   - *Hiện tượng:* Trong QA candidate W5b (`d16a9b2`), `OutboxDispatcherTests.Dispatcher_StoppingCancelledDuringReschedule_*` (frozen) fail 1/8 lần (`baseline d24af85` 0/10, `candidate` 0/10).
   - *Nguyên nhân gốc:* Không phải hồi quy (đường tuần tự `C=1` không đổi); hàm `SYSUTCDATETIME()` trong container `mssql 2022` nhảy tick ~`4.07 ms`, nên các dòng chèn liên tiếp trùng `NextAttemptAtUtc`/`CreatedAtUtc` và `ORDER BY` khi claim rơi về `Guid Id` ngẫu nhiên. Đã ghi nhận bằng ruling **`R10-26`** và đưa vào backlog hậu `rc.2`.

---

## 10. Còn mở

Các hạng mục sau đã được ghi nhận từ kết quả đo cuối Phase 10 (`@49211db`) để xử lý tiếp hậu `rc.2` (không thuộc phạm vi sửa code của báo cáo này):

1. **Thông lượng consumer RabbitMQ (`rabbitmq.e2e` chỉ +16%, `p50 ~4.07 s`, consume vẫn là nghẽn):**
   - Sau `ADR-035`, `rabbitmq.e2e` tăng từ `10,020.3` lên `11,607.1 msg/s` (`+15.8%`, `p50 = 4,067.33 ms`, `p99 = 5,677.06 ms`), vẫn kém xa `rabbitmq.publish` (`38,001.5 msg/s`) và `kafka.e2e` (`38,451.9 msg/s`) — đường consume/dispatch trên RabbitMQ vẫn là nút thắt cổ chai.
2. **Dao động CPU lai & ghim affinity cho benchmark (`i7-13700H` P-core/E-core):**
   - Đối chứng `Baseline_StjDirect` qua 5 lần lặp `@49211db` dao động **`316 / 238 / 237 / 348 / 349 ns`** (cùng các lượt `rep2-standby`/`rep3–5-slow` sau Modern Standby phải chạy lại), khiến `A1`, `A2`, `B1` chồng `min–max` dù median giảm. Giả thuyết (chưa xác nhận) là luồng benchmark bị OS điều phối lên E-core trên CPU lai Intel `i7-13700H`; cần khảo sát ghim `ProcessorAffinity` (P-core) và cô lập môi trường BDN khỏi trạng thái ngủ.
3. **`Sequence bigint IDENTITY` tie-breaker cho SQL Server Outbox (`R10-26`, post-`rc.2`):**
   - Do liên quan thay đổi schema `OutboxDeliveries`, hoãn sang sau `1.0.0-rc.2`: bổ sung cột `Sequence bigint IDENTITY` làm tie-breaker trong chỉ mục claim và `ORDER BY` để bảo đảm thứ tự FIFO tất định khi nhiều dòng được chèn trong cùng tick ~`4.07 ms` của `SYSUTCDATETIME()`.
4. **Tạo `IChannel` RabbitMQ mới sau recovery để khôi phục batch ack (`ADR-035`):**
   - Hiện tại khi `OnChannelShutdown` xảy ra, `ChannelAckBatcher` trên kênh đó chuyển an toàn sang ack đơn vĩnh viễn (kèm ghi nhận guard hot-spin nếu bộ đếm lệch). Cần bổ sung tạo `IChannel` mới sau recovery để cấp `ChannelAckBatcher` mới và bật lại cumulative batch ack `multiple: true`.
5. **Kafka consumer `truncated-log` P2 (`w5-kafka-consumer` deferred P2):**
   - Trong kịch bản hiếm gặp log bị cắt cụt (unclean leader election) làm offset broker nhỏ hơn target, `PartitionWorker` có thể lặp seek cho tới kỳ rebalance tiếp theo; kèm backlog IT tải với `PartitionQueueCapacity = 1` và comment bất biến ở đầu `PartitionWorker`.

---

## 11. Tái lập kết quả (Reproduce)

Chạy từ thư mục gốc repo với .NET SDK `11.0.100` (`global.json`), máy rảnh và `dotnet build-server shutdown` trước khi đo:

```powershell
# 1. Comparison & Frameworks (BDN DefaultJob)
pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks.Comparison -Job default -Filter '*' -Label p10
pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks.Frameworks -Job default -Filter '*' -Label frameworks

# 2. Cold Start (20 lần chạy tuần tự mỗi case)
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.ColdStart -- --runs 20

# 3. Messaging BDN (5 lần lặp, kiểm parity trước, chạy từng lớp với thứ tự xáo trộn seed 20261203)
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Messaging -- --verify-parity
dotnet run -c Release -f net10.0 --project tests/Benchmarks/Aster.Benchmarks.Messaging -- --job default --filter "*<BenchmarkClass>*" --exporters fulljson

# 4. Load Harness — cấu hình "sau" tiêu biểu (cần Docker Desktop/Engine đang chạy)
pwsh eng/scripts/load.ps1 -Scenario rabbitmq.publish,rabbitmq.e2e,redis.publish,redis.e2e -Label after-broker -Messages 100000 -Warmup 5000 -PublishMode batch -BatchSize 100 -Repeat 3 -MaxDuration 600s
pwsh eng/scripts/load.ps1 -Scenario kafka.publish,kafka.e2e -Label after-kafka -Messages 100000 -Warmup 5000 -PublishMode batch -BatchSize 100 -KafkaLingerMs 5 -KafkaCompression lz4 -Repeat 3 -MaxDuration 1800s
pwsh eng/scripts/load.ps1 -Scenario outbox.sqlserver.rabbitmq,outbox.postgresql.rabbitmq,outbox.mongodb.rabbitmq -Label after-outbox -Messages 100000 -Warmup 5000 -OutboxConcurrency 8 -OutboxBatch 100 -Repeat 3 -MaxDuration 1800s
pwsh eng/scripts/load.ps1 -Scenario inbox.sqlserver -Label after-inbox -Messages 100000 -Warmup 5000 -InboxDuplicates 0.2 -InboxCheck check-first -Repeat 3 -MaxDuration 1800s
```
