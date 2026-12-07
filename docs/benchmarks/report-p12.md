# Báo cáo Benchmark & Load — Phase 12 (`1.0.0-rc.4`)

> **Trạng thái:** Báo cáo tổng hợp chính thức Phase 12 (`2026-12-06` – `2026-12-07`). Gồm hai đợt đo trên nhánh `integration/aster-p6`:
> - **Đợt 1 (giữa Phase 12, `c2f7f19`):** sau Wave B1 (pipelining RabbitMQ publisher, ADR-040) và Wave B2 (Dapper persistence). Đã có số so sánh với rc.3, chaos và soak RabbitMQ 1 giờ.
> - **Đợt 2 (xác nhận rc.4, `776fa8b`):** sau khi gộp sửa prefetch mặc định, tối ưu Dapper, outbox SQL Server (ID theo thứ tự clustered key, retry mark-published, ADR-041) và đổi tên API GA.
>
> **Giới hạn phạm vi:** Mọi số đo đều chạy trên **một máy trạm** (Docker Desktop / WSL2 cho broker và DB). Không suy ra năng lực production phân tán; chỉ dùng để so sánh trước/sau hoặc giữa các thư viện trên cùng máy và cùng cấu hình (ADR-024, ADR-025, ADR-030).
>
> Số liệu thô: `artifacts/p12-measure/` (đợt 1) và `artifacts/p12-rc4-measure/` (đợt 2), đều gitignored. Mỗi config có `command.txt`, `console.log`, `*.jsonl` và BDN `summary.json`.

---

## 1. Môi trường & phương pháp

Giống Phase 11 (xem [report-p11.md](report-p11.md) §1–2), với các khác biệt sau:

| Thành phần | Giá trị |
|---|---|
| CPU / affinity | i7-13700H, ghim P-core `0xFFF` (`--affinity auto`, BDN `--affinity 4095`) |
| .NET | SDK `11.0.100` (global.json), runtime **.NET 10.0.15** (p11: 10.0.12) |
| Container | 2 CPU / 2 GiB mỗi container, image pin digest như p11. SQL Server: `MSSQL_MEMORY_LIMIT_MB=1536` (đợt 2) |
| Đối chứng | MassTransit 8.5.12, WolverineFx 6.67.0, MediatR 12.5.0, Mediator (martinothamar) 3.0.2, AutoMapper 14.0.0, Mapperly 4.3.1, Mapster 10.0.14 |
| Control máy | A4 `Baseline_StjDirect` đo ở đầu và cuối mỗi cửa sổ đo |

**Quy tắc kết luận (không đổi):** báo `Median (Min–Max)` qua các lần lặp. Chỉ kết luận nhanh/chậm hơn khi hai khoảng `Min–Max` **không chồng lấn**; chồng lấn thì ghi "không kết luận" (inconclusive). Một thay đổi cũng chỉ được quy cho code khi các thư viện đối chứng **không** dịch chuyển cùng chiều.

**Trôi máy (host drift) ở đợt 2:**
- Control lúc bắt đầu: 216,66 ns (211,90–222,77). Control lúc kết thúc khối chính: 227,90 ns (221,41–228,82), tăng khoảng 5%.
- Chênh lệch micro ≤ 5% ở cuối cửa sổ được coi là do máy, không phải code.
- Block 10 (Mapping) chạy khi một trình giả lập Android đang chạy trên máy. Control lên 263–273 ns, nên số tuyệt đối của Block 10 không so được với p11/p12. Block này chỉ so rc.3 với rc.4 xen kẽ trong cùng phiên.

---

## 2. Tóm tắt kết quả chính (rc.4)

| Hạng mục | Kết quả | Ghi chú |
|---|---|---|
| RabbitMQ e2e, prefetch mặc định của thư viện | **28.654 msg/s (25.765–29.131)** | **Gấp 6,0 lần** rc.3 (4.749 khi prefetch mặc định thực tế bị chặn ở 16). Ngang mức tốt nhất khi đặt tay 1024 |
| C2 RabbitMQ + Mediator | **3.928 msg/s (3.838–3.952)**, p50 59 ms, 0 trùng | rc.3: 2.031. Hơn MassTransit **+31%**, hơn Wolverine **+12%** (không chồng lấn) |
| C1 publish → consume | 4.400 msg/s (4.244–4.429) | Hơn MassTransit +12,5%. So với Wolverine: chồng lấn, không kết luận |
| Outbox drain PostgreSQL | Dapper **6.061** so với EF 2.772 msg/s | Dapper **nhanh gấp 2,19 lần** |
| Inbox SQL Server | Dapper **2.276** so với EF 1.667 msg/s | Dapper **+36,5%** (không chồng lấn nhưng sát) |
| Outbox drain SQL Server | Dapper 3.241 so với EF 3.242 msg/s | **Ngang nhau**. Kết quả "EF +6%" của đợt 1 là do trôi máy giữa hai lần đo cách nhau 1,5 giờ |
| Enqueue phía client (BDN) | Dapper **1,9 µs** so với EF 7,7 µs (đơn); **32,1 µs** so với 375 µs (batch 64) | Dapper nhanh gấp **4,0** và **11,7 lần**, cấp phát ít hơn 2,2 và 3,9 lần |
| Soak outbox SQL Server → RabbitMQ, 15 phút, 500 msg/s | 498,1 msg/s, 0 mất, 0 trùng, 0 deadlock, p99 1,9 s | **Chạy ở SQL 1280 MB (lệch cấu hình chuẩn)**, xem §6 |
| Hồi quy micro (Messaging / Mediator / Mapping) | **Không có hồi quy do code** | Mọi dịch chuyển đều trùng với dịch chuyển của control hoặc thư viện đối chứng |

---

## 3. RabbitMQ

### 3.1 Prefetch mặc định (sửa trong rc.4)

rc.3 và đầu Phase 12: prefetch mặc định của consumer bị giới hạn ngân sách bộ nhớ đẩy xuống khoảng 16, nên cấu hình "để mặc định" chỉ đạt 4.749 msg/s. rc.4 làm ngân sách bộ nhớ thành opt-in (`ConsumerPrefetchMemoryBudgetBytes = null`) và khôi phục công thức tự động (durable: `Clamp(concurrency × 64, 256, 1024)`).

Cấu hình đo: `rabbitmq.e2e`, 100k msg, 512 B, 16 producer, batch publish 100, connection publisher riêng, lặp 5 lần.

| Cấu hình | Msg/s median (min–max) | p50 |
|---|---|---|
| Mặc định thư viện (`--prefetch auto`) | **28.654 (25.765–29.131)** | 326 ms |
| Prefetch 64 (mặc định riêng của harness khi bỏ cờ `--prefetch`) | 13.823 (12.579–13.977) | 3,4 s |
| Đợt 1: prefetch 1024 đặt tay (tốt nhất) | 28.343 (26.108–28.712) | 361 ms |

**Lưu ý (historical `1.0.0-rc.4`):** khi đo đợt P12, nếu bỏ cờ `--prefetch`, scenario `rabbitmq.e2e` của harness tự gửi giá trị `64` (`RabbitMqE2EScenario.cs:50`), nên giá trị mặc định thật của thư viện được đo bằng `--prefetch auto`. *(Lỗi fallback `64` trong `RabbitMqE2EScenario` và `eng/scripts/load.ps1` đã được sửa sau `rc.4` để bỏ `--prefetch` dùng mặc định thư viện `PrefetchCount = null`.)*

### 3.2 Pipelining publisher (ADR-040) — C1/C2 so với MassTransit và Wolverine

Cấu hình: 100k msg, 512 B, 16 producer, consumer concurrency 16, prefetch 64, publish đơn, lặp 5 lần.

| Kịch bản | ASTER rc.4 | ASTER đợt 1 | MassTransit | Wolverine |
|---|---|---|---|---|
| C1 msg/s | **4.400 (4.244–4.429)** | 4.242 | 3.911 (3.900–4.014) | 4.339 (4.171–4.437) |
| C2 msg/s | **3.928 (3.838–3.952)** | 3.819 (3.748–3.854) | 2.999 (2.922–3.022) | 3.495 (2.213–3.758) |
| C2 p50 | **59 ms** | 70,5 ms | 2,1 s | 163 ms |
| C2 trùng lặp | **0** | 0 | 0 | 48 |

- C2 tăng từ 2.031 msg/s (rc.3) lên 3.928 msg/s. Hai giá trị rc.4 và đợt 1 chồng lấn, tức ổn định.
- Ở đợt 1, tăng `PublisherChannelCount` lên 64 không còn giúp gì: thông lượng chồng lấn, còn p99 tệ hơn. Mặc định 16 là phù hợp.

### 3.3 Đợt 1 (`c2f7f19`): chaos & soak

- **Chaos:** 15/15 kịch bản phục hồi, 0 message thiếu.
- **Soak RabbitMQ 1 giờ:** thông lượng phẳng (10 mẫu đầu 1.579 msg/s, 10 mẫu cuối 1.584 msg/s), backlog 0, không rò rỉ. Mục tiêu 10k msg/s không đạt do harness dùng 16 producer tuần tự; đây là giới hạn harness, đã ghi nhận.
- Lần chạy đầu của đợt 1 đo được prefetch mặc định thực tế bằng 16 (−83%). Lỗi này đã sửa ở rc.4 (§3.1).

---

## 4. Persistence: Dapper so với EF Core

### 4.1 DB thật (LoadHarness, A/B xen kẽ, lặp 3 lần)

| Kịch bản | EF Core msg/s | Dapper msg/s | Kết luận |
|---|---|---|---|
| Outbox drain SQL Server | 3.242 (3.238–3.292) | 3.241 (3.160–3.287) | Chồng lấn → ngang nhau |
| Outbox drain PostgreSQL | 2.772 (2.721–2.773) | 6.061 (5.974–6.126) | **Dapper nhanh gấp 2,19 lần** |
| Inbox SQL Server | 1.667 (1.647–1.766) | 2.276 (1.785–2.288) | **Dapper +36,5%** (không chồng lấn, biên hẹp) |

Ở đợt 1 các con số tương ứng là: PG drain Dapper 2,24× EF, inbox Dapper +24%, SQL Server drain "EF +6%". Số "EF +6%" không lặp lại được khi chạy xen kẽ A/B. Mỗi lượt drain Dapper trên SQL Server giảm từ khoảng 370 s xuống 170 s, nhanh hơn đợt 1 khoảng 8%.

### 4.2 Micro-benchmark enqueue (BDN DefaultJob, lặp 3 lần, SQL Server dialect)

| Benchmark | Thời gian | Cấp phát |
|---|---|---|
| `EnqueueSingle_EfCore_SaveChanges` | 7.727 ns (7.555–7.977) | 18.120 B |
| **`EnqueueSingle_Dapper_ShippedProvider`** | **1.915 ns (1.825–1.938)** | 8.344 B |
| `EnqueueBatch64_EfCore_SaveChanges` | 375,4 µs (373,8–398,2) | 800.712 B |
| **`EnqueueBatch64_Dapper_ShippedProvider`** | **32,1 µs (31,8–32,3)** | 202.776 B |
| `EnqueueBatch64_SqlCommand_DynamicParameters` (đường cũ, tham chiếu) | 6.060 µs | 393.309 B |
| `EnqueueBatch64_SqlCommand_ShippedProvider` | 21,4 µs (21,4–21,9) | 209.888 B |

Tối ưu Dapper trong Phase 12, đo trên SQL Server thật trong integration test:

| Chỉ số | Trước | Sau |
|---|---|---|
| Số plan trong plan cache, 200 lần enqueue đơn | 200 | **1** |
| Round trip cho mỗi batch multi-row | 3 | **2** |
| Batch 16 msg | 20,4 ms | 13,1 ms |
| Batch 31 msg | 42,4 ms | 26,6 ms |
| Batch 64 msg | 114,3 ms | 73,0 ms |

- Từ 32 message trở lên dùng `SqlBulkCopy`: batch 64 mất 24,6 ms, batch 150 mất 65,7 ms. `BulkInsertThreshold = 32` được giữ theo số đo.
- Dựng tham số cho batch 64: từ 6,1 ms còn 21 µs (`SqlParameterList` O(n) thay cho `DynamicParameters`).

---

## 5. Outbox SQL Server: ID theo thứ tự clustered key (ADR-041)

**Nguyên nhân gốc (RCA đợt 1):**
- SQL Server so sánh `uniqueidentifier` theo byte 10–15 trước. Vì vậy UUIDv7 bị chèn vào vị trí ngẫu nhiên trong clustered PK, dẫn tới page split, phân mảnh và deadlock khi cleanup.
- `MarkPublishedBatch` chỉ chạy một lần với timeout 5 s, nên bản trùng xuất hiện theo bội số 100.

**Soak A/B 15 phút, cùng cấu hình** (lane fix1, `ee23c59`, saturate khoảng 1.000 msg/s):

| Chỉ số | UUIDv7 cũ | ID SQL Server mới |
|---|---|---|
| Thông lượng | 742 msg/s | **1.015 msg/s (+37%)** |
| Deadlock khi cleanup (EventId 3202) | 13 | **0** |
| Số trang `PK_OutboxMessages` | 88.711 | khoảng một nửa |
| Tiêu chí soak | FAIL (RSS +6,5%) | PASS |

- Integration test 8 writer đồng thời cho thấy phân mảnh logic khoảng 45–50% với ID mới, so với khoảng 99% với UUIDv7.
- **Mật độ trang và số trang thì tương đương** giữa hai bên. ID mới chuyển page split về cuối cây chứ không loại bỏ chúng. Test được đặt tên theo đúng điều này.
- p99 của run ID mới cao hơn vì run đó bị bão hoà (backlog chạm trần 50k), không so latency được.
- Retry mark-published (timeout mỗi lần 5 s, ngân sách lease quyết định có thử tiếp hay không) chưa được kích hoạt trong soak (`BatchMarkFailed = 0`). Bằng chứng cho phần này nằm ở unit test.

---

## 6. Soak outbox SQL Server ở rc.4 và lỗi bộ nhớ SQL Server (lệch cấu hình)

**Kết quả chính thức:** 15 phút, 500 msg/s (khoảng 50% công suất), `--sql-memory-mb 1280`:
- Thông lượng 498,1 msg/s; theo từng phút 474–502.
- 0 mất, 0 trùng, 0 deadlock, 0 cảnh báo.
- p50 52 ms, p99 1,9 s, max 5,5 s.
- Backlog 7–27, một lần vọt lên 108.
- RSS tăng theo độ dốc 12,4%/giờ, vượt hướng dẫn 10%/giờ. Mức tăng chỉ +6 MiB và phẳng ở 5 mẫu cuối, nhưng 15 phút quá ngắn để kết luận có rò rỉ hay không. Cần một soak dài hơn trước GA.

**Lỗi ở 1536 MB:**
- 3 trên 4 lần chạy SQL Server ở 1536 MB trong cửa sổ đo bị lỗi 701/596 ("insufficient system memory in resource pool 'default'/'internal'") ngay trong 1 phút đầu, cả ở một scenario không phải soak.
- **Điều tra nguyên nhân:**
  - Đọc diff `ee23c59..776fa8b` không thấy thay đổi code nào có thể gây ra lỗi này. Cả 6 giả thuyết đều bị loại.
  - **Thí nghiệm quyết định (Block 11):** chạy liền nhau ở 1536 MB, `ee23c59` và `776fa8b` **đều PASS**.
  - `sys.dm_os_process_memory` cho thấy SQL Server dùng 100% target 1536 MB và commit limit giảm dần. Container không bị OOM.
- **Kết luận:** lỗi do môi trường, vì 1536 MB trong container 2 GiB là sát ngưỡng. Không phải lỗi thư viện.
- **Backlog harness:** hạ mặc định xuống 1280 MB hoặc nâng giới hạn container.
- **Backlog thư viện (P2):** lỗi 701/8645 hiện bị phân loại là lỗi không tạm thời nên dispatcher không retry mark, chỉ chờ lease hết hạn.

---

## 7. Kiểm tra hồi quy micro

| Nhóm | Kết quả |
|---|---|
| Messaging A1/A2, B1/B2 (so với đợt 1) | Mọi dòng ASTER chồng lấn. **B1/B2 + control so với p11 Step 4B: PASS (hợp lệ)**. Lần so sánh ở đợt 1 bị INVALID vì thiếu control; lần này đã sửa |
| Mediator Send (so với đợt 1) | `Send_TwoBehaviors_AsterRuntime` +5,27% (không chồng lấn); 2 dòng khác +3,3–3,6%. Control MediatR/Mediator trong cùng run cũng chậm hơn 2,9–3,8%, và **code Mediator không đổi từ rc.3** (chỉ README). Kết luận: trôi máy, không phải hồi quy |
| Mediator Publish (so với p11) | ASTER nhanh hơn 11–16%, nhưng các thư viện đối chứng cũng nhanh hơn 6–18%, tức do runtime/máy |
| Mapping cold start (rc.3 so với rc.4 xen kẽ) | Mọi case chồng lấn. aster-generated 20,99 so với 20,20 ms; aster-runtime 71,05 so với 72,04 ms. Cấp phát của aster-runtime: rc.4 116.916–122.912 B, rc.3 116.828–116.984 B (chồng lấn sát) |
| Mapping steady state (Flat10 / Nested3, 17 method) | Chỉ `Flat AsterGenerated` nhanh hơn 7,5% (23,46 so với 25,36 ns), các dòng khác đều chồng lấn. Cấp phát giống hệt. Máy nhiễu nên đọc thận trọng |

Vị trí so với thư viện khác (số tương đối từ p11/p12, không đổi thứ hạng):
- **Mediator:** ASTER nhanh nhất ở Send không behavior và Publish; đứng sau martinothamar ở Send kèm 2 behavior.
- **Mapping cold start:** ASTER generated khoảng 2 lần Mapperly/Mapster-tool, nhanh hơn AutoMapper/Mapster runtime khoảng 5 lần.

---

## 8. Chưa chạy (Not run)

| Hạng mục | Lý do |
|---|---|
| Soak outbox SQL Server 15 phút ở 1536 MB | Lỗi môi trường (§6). Soak 2 phút ở 1536 MB thì PASS |
| Soak dài (≥ 1 giờ) cho outbox SQL Server | Ngoài phạm vi rc.4. Cần làm trước GA để kết luận về độ dốc RSS |
| `MaxInFlightPublishesPerChannel` 128 so với 1 | Harness không có tuỳ chọn cho tham số này |
| Tải enqueue Dapper trên DB thật; BDN persistence cho PostgreSQL | Chưa có scenario; BDN chỉ có dialect SQL Server |
| Dapper Plus | Cần license |
| Chaos, Kafka, soak RabbitMQ 1 giờ ở rc.4 | Đã chạy ở đợt 1. rc.4 không đổi đường code liên quan ngoài prefetch |
| ApiCompat cho 3 package Dapper mới | Package mới, chưa có baseline |

---

## Phụ lục — Soak outbox SQL Server 1 giờ (`240d184`, 2026-12-07)

Mục đích: trả lời câu hỏi độ dốc RSS 12,4%/giờ của lần soak 15 phút (§6). Cấu hình: `soak.outbox.sqlserver.rabbitmq`, 500 msg/s, đo 3.600 s cộng 90 s warmup, SQL 1280 MB (mặc định harness mới), affinity P-core, ID `sqlserver-monotonic`. Số liệu thô: `artifacts/p13-soak-1h/` (gitignored).

| Chỉ số | Kết quả |
|---|---|
| Kết quả | **PASSED** |
| Số message đo / msg/s | 1.789.139 / 497,0 |
| Mất / trùng | **0 / 0** |
| RSS gốc → đỉnh → cuối | 153,9 → 164,2 → 156,0 MiB (+1,36%) |
| Độ dốc RSS cả giờ / 30 phút đầu / 30 phút cuối | **−0,68%/giờ** / +10,4%/giờ / −14,3%/giờ |
| Deadlock cleanup / lỗi mark / lease lost / cảnh báo | 0 / 0 / 0 / 0 |
| Handle / TCP / connection / channel broker | ổn định (746→757, 14, 2, 17) |
| `PK_OutboxMessages` | frag 51,6%, space used 62,3%, 25.905 trang |
| Bộ nhớ container SQL | tăng tới 1,40 GiB trong khoảng 40 phút đầu rồi phẳng (1,36–1,40 GiB trên 2 GiB) |

**Kết luận về RSS: đây là tăng do warm-up rồi chững lại, không phải rò rỉ.**
- RSS tăng trong 20 phút đầu, giữ ở 161–164 MiB, rồi giảm về 154–156 MiB trong 10 phút cuối. Private bytes và managed heap có cùng hình dạng.
- Con số 12,4%/giờ ở rc.4 chỉ là hồi quy trên đoạn warm-up 15 phút.

**Hạn chế (ghi trung thực):**
- p99 29 s và max 43 s trùng khớp với 4 đỉnh backlog (tối đa 11.758). Cả 4 đỉnh đều rơi vào 2 khoảng có `dotnet build` chạy song song trên cùng máy (khoảng 20 tiến trình MSBuild), ở 20 phút đầu.
- 40 phút cuối không có tiến trình nào chạy song song: thông lượng theo phút 481–502 msg/s, backlog tối đa 30–311.
- Harness chỉ giữ một histogram latency cho cả run, nên không tách được p99 riêng cho 40 phút sạch. Cần chạy lại trên máy rảnh hoàn toàn để có tail latency sạch.
