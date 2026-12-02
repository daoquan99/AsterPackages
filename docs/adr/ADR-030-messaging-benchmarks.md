# ADR-030 — Benchmark messaging: micro-benchmark Aster, so sánh MassTransit 8 / Wolverine, Messaging + Mediator (W4c) — DRAFT

Trạng thái: **Accepted** (Coordinator [ruling] sau 2 vòng phản biện, 2026-12-02: vòng 1 4 BLOCKER + 9 P1 ⇒ §R1; vòng 2 0 BLOCKER, 1 P1 nhất quán văn bản + 3 P2 ⇒ đã sửa thân bài, quy tắc kết luận load, BDN mỗi framework một lớp/process, tên test pin RabbitMQ.Client). Phạm vi: chỉ project benchmark/load (không packable); **không sửa core/src** (quyết định người dùng: giữ core). Mục tiêu đo theo người dùng: chục–trăm nghìn msg/s, một máy + Docker, không suy ra capacity production.

## §R1. [revise] sau phản biện vòng 1 (ưu tiên §R1 > thân bài)
- **R30-1 (B1 driver trung lập).** Load so sánh dùng `IComparisonDriver { StartAsync(ct), PublishAsync(seq, ct), StopAsync(ct) }`, mỗi framework một driver. Vòng producer (16 worker, sequence `Interlocked`, payload `ComparisonMessage(long Seq, long SentTicks, string Padding)` — record thuần, không attribute framework) dùng chung; handler của mỗi driver gọi chung `LoadCorrectnessTracker`. "Payload 512 B" = **body sau serialize** giống nhau; kích thước **on-wire thực tế** mỗi framework (đọc 1 message mẫu qua management API) được báo cáo, không san bằng envelope.
- **R30-2 (B2 confirm).** Bảng trong ADR + report: cấu hình để publish chỉ hoàn tất sau broker confirm — Aster `PublisherConfirms = true`; MassTransit `PublisherConfirmation = true` (await confirm); Wolverine: nếu không có chế độ await-confirm per-call thì ghi rõ. **Chỉ số chính = thông lượng đầu-cuối** (từ lúc bắt đầu publish tới khi tracker nhận đủ N, gồm thời gian xả buffer gửi); thông lượng lời gọi publish **không** đem so. Assert mẫu: message persistent (`delivery_mode=2`) và số message trong queue khớp (management API).
- **R30-3 (B3 topology).** Harness **khai báo trước** cùng một topology (1 exchange direct durable + 1 queue durable + binding) và tắt auto-provision (MassTransit `ConfigureConsumeTopology = false`, publish tới exchange đã khai báo; Wolverine không `AutoProvision`, dùng queue/exchange có sẵn). Tắt queue lỗi/skip/DLQ phụ của mọi bên; ack sau khi handler xong. Assert in-flight handler tối đa ≤ 16 và ≥ 2 sau warmup. Báo số connection/channel mỗi framework (management API).
- **R30-4 (B4 Wolverine).** Assert không có `IMessageStore`/durability agent, endpoint buffered; codegen được làm nóng trước khi đo, ghi mode codegen vào knobs. Mọi project bench/load: discovery tường minh — MassTransit chỉ đăng ký consumer của nó, Wolverine `DisableConventionalDiscovery` + đăng ký handler tường minh, Aster handler gắn `[WolverineIgnore]` như mẫu `FrameworkFixtures`.
- **R30-5 (P1-1 TCS).** Mỗi op một `TaskCompletionSource(RunContinuationsAsynchronously)` (hoặc `ManualResetValueTaskSourceCore` tái dùng — ghi rõ), handler mang `seq` và bỏ qua completion cũ; `IterationCleanup` assert số handler = số op. Không `Task.Delay`/poll.
- **R30-6 (P1-2 alloc).** Ghi chú B/op là toàn process trong iteration; thêm benchmark **noise floor** (host chạy rỗng) cho mỗi framework; tắt health check/agent nền; `InvocationCount`/`UnrollFactor` đặt tường minh; `[GcServer(false)]`, `[GcConcurrent(false)]` đồng nhất.
- **R30-7 (P1-3/P1-5 B1 ngữ nghĩa).** Bảng ngữ nghĩa có hàng: serialize trên đường in-memory (có/không), DI scope per message, mô hình dispatch, concurrency (đặt tường minh =1: Wolverine `MaximumParallelMessages(1)`, MassTransit `ConcurrentMessageLimit=1`). B1 chạy **2 biến thể**: (a) mặc định của framework, (b) ép serialize ở mọi bên (nếu framework không hỗ trợ ép thì ghi N/A). Handler assert giá trị field (round-trip), log serializer thực dùng. B1/B2 là độ trễ đơn, **không** so với C1.
- **R30-8 (P1-4 B2 luồng).** Luồng cố định 3 bước, đếm và assert thứ tự: (1) consume `OrderPlaced` → (2) mediator `ReserveStock` trả `StockReservation(bool Ok, int Qty)` → (3) publish `StockReserved` → handler cuối. Aster: consumer → `IMediator.Send` → `IPublishEndpoint`. MassTransit: consumer InMemory → MassTransit Mediator (`IScopedMediator`) → `context.Publish` — ghi nhãn "2 stack MassTransit". Wolverine: handler → `IMessageBus.InvokeAsync<StockReservation>` → cascading/`PublishAsync`.
- **R30-9 (P1-6/P1-7 chạy).** Mỗi (framework, lần lặp) chạy trong **process riêng** + container broker mới; thứ tự ngẫu nhiên với seed cố định, ghi vào report; **≥ 5 lần lặp**, báo median + min/max; warmup theo thời gian ≥ 10 s hoặc tới khi thông lượng cửa sổ 1 s ổn định ±10%; cấu hình `TieredPGO`/`TieredCompilation` giống nhau; báo CPU broker (`docker stats`) bên cạnh CPU client; ghi rõ producer và consumer chung một process.
- **R30-10 (P1-8 A3).** Bỏ "outbox overhead". Thay bằng **A3 EnvelopeBuild**: dựng envelope + serialize + gọi `IOutboxStore` no-op (CPU/alloc thuần của Aster). Cấm so với framework khác và cấm gọi là "chi phí outbox"; chi phí outbox thật trỏ tới scenario load SqlServer/PostgreSql/MongoDb.
- **R30-11 (P1-9 dependency).** Ghim một `RabbitMQ.Client` duy nhất (7.3.0 của CPM) cho project load; pin là entry trung tâm CPM, **cấm** `VersionOverride`; build fail nếu graph resolve khác — architecture test mới `BenchmarkDependencies_RabbitMqClient_SingleCentralVersion` (đọc `project.assets.json` của project load/bench, assert chỉ một version `RabbitMQ.Client` = CPM). Ghi version resolve + license **toàn bộ tập bắc cầu** (JasperFx, Lamar…, MassTransit.*) vào report; thêm vào kiểm tra license (`eng/scripts/licenses.ps1`) và luật cấm ở `src/**` (nêu tên test). NuGetAudit high ⇒ fail build, moderate/low ⇒ ghi lại.
- **R30-12 (P2).** Aster InMemory dùng transport InMemory của thư viện (không phải `HarnessLocalTransport`). A4 source-gen có đối chứng âm: resolver đếm số lần được gọi > 0. A4 Newtonsoft assert `TypeNameHandling.None`. `bench.ps1` fail khi output rỗng. Smoke load N nhỏ chạy đủ 3 driver qua tracker. Image broker pin theo digest. Lane `w4c-bench-serializer` **gộp** vào `w4c-load-compare` (wave 2).

## 1. Bối cảnh
Phase 10 đã có: BDN Mediator/Mapping so với MediatR/Mapster…, bảng framework (MassTransit Mediator, Foundatio, Wolverine — chỉ phần mediator), load harness Aster trước/sau tối ưu. Thiếu: (a) micro-benchmark đường nóng messaging của chính Aster, (b) so messaging với MassTransit/Wolverine, (c) kịch bản đầu-cuối Messaging + Mediator, (d) chi phí serializer.

## 2. Quyết định

### 2.1 Project
- Mới: `tests/Benchmarks/Aster.Benchmarks.Messaging` (net10.0, exe, BDN `0.15.8`, không packable). Chứa A1–A4 (Aster-only) và B1–B2 (so trong process). Tách khỏi `Aster.Benchmarks.Frameworks` để không đụng parity/fixture đã duyệt.
- Load harness: thêm `tests/Load/Aster.LoadHarness/Scenarios/Comparison/**` cho C1–C2 (RabbitMQ thật). Scenario id: `compare.rabbitmq.e2e.{aster|masstransit|wolverine}`, `compare.rabbitmq.mediator.{aster|masstransit|wolverine}`.
- `eng/scripts/bench.ps1`: `ValidateSet` thêm `Aster.Benchmarks.Frameworks`, `Aster.Benchmarks.Messaging` (hiện thiếu Frameworks).

### 2.2 Dependency (CPM, chỉ project benchmark/load; architecture test cấm ở `src/**`)
| Package | Version | Ghi chú |
|---|---|---|
| `MassTransit.RabbitMQ` | 8.5.12 (khớp `MassTransit` 8.5.12) | Apache-2.0; guard major 8 (ADR-024) mở rộng cho mọi `MassTransit.*` |
| `WolverineFx.RabbitMQ` | 6.67.0 (khớp `WolverineFx`) | MIT |
| `Newtonsoft.Json` | theo lane w4c-newtonsoft (≥ 13.0.3) | chỉ để đo serializer qua package mở rộng Aster |
Restore dưới NuGetAudit, ghi advisory; license kiểm trong report.

### 2.3 Benchmark Aster-only (BDN, `[MemoryDiagnoser]`, DefaultJob ở cửa sổ đo)
- **A1 InMemory publish→consume 1 message** (await tới khi handler chạy xong, dùng `TaskCompletionSource` reset mỗi op; không tính khởi động host — host dựng trong `GlobalSetup`).
- **A2 Batch:** `PublishBatch` 100 message vs 100 × `Publish` qua InMemory; báo ns/message và B/message.
- **A3 EnvelopeBuild** (R30-10): dựng envelope + serialize + gọi `IOutboxStore` no-op — CPU/alloc thuần của Aster; không so với framework khác, không gọi là "chi phí outbox" (chi phí outbox thật: scenario load SqlServer/PostgreSql/MongoDb).
- **A4 Serializer** (payload nhỏ ~200 B và trung bình ~2 KB, cùng một contract): STJ reflection (mặc định Aster), STJ source-gen (`JsonSerializerContext` truyền qua options — không đổi core), `NewtonsoftJsonMessageSerializer` (package mở rộng). Serialize, Deserialize riêng. Parity: 3 serializer round-trip ra object bằng nhau (so sánh giá trị), và byte STJ reflection == STJ source-gen.

### 2.4 So trong process (BDN) — B1/B2
- **B1 publish→consume 1 message:** Aster InMemory vs MassTransit InMemory transport (`UsingInMemory`) vs Wolverine local queue (`PublishAsync` tới local queue, durable **tắt**).
- **B2 Messaging + Mediator đầu-cuối:** consume `OrderPlaced` → gửi `ReserveStock` qua mediator (luồng 3 bước cố định theo R30-8: Aster `IMediator.Send`; MassTransit consumer InMemory → MassTransit Mediator `IScopedMediator` — nhãn "2 stack"; Wolverine `IMessageBus.InvokeAsync<StockReservation>`) → publish `StockReserved` → handler cuối đánh dấu hoàn tất. Đo tới khi handler cuối chạy.
- Fairness (bắt buộc, assert trong `GlobalSetup` — fail ⇒ benchmark không chạy):
  - Mỗi framework xử lý **đúng 1 lần** mỗi message trong vòng warmup kiểm tra (đếm handler).
  - Tắt retry/redelivery, outbox, saga, tracing/OTel, logging (`NullLoggerFactory`/mức Warning) ở **mọi** bên; cùng serializer họ JSON (System.Text.Json nếu framework hỗ trợ — ghi rõ nếu không).
  - Concurrency = 1 cho B1/B2 (đo độ trễ đơn), ghi rõ.
  - Handler rỗng tương đương (cùng công việc: tăng counter + set TCS).
- Bảng khác biệt ngữ nghĩa bắt buộc trong báo cáo: retry mặc định, topology tự tạo, serializer mặc định, cơ chế dispatch (Wolverine dynamic codegen — gắn nhãn như W1), MassTransit consume context/scope per message, có/không DI scope per message ở Aster.

### 2.5 So qua RabbitMQ thật (load harness) — C1/C2
- **C1 e2e:** producer publish N message → consumer xử lý → đếm; Aster `RabbitMqTransport` vs `MassTransit.RabbitMQ` vs `WolverineFx.RabbitMQ`.
- **C2 Messaging + Mediator** như B2 nhưng qua RabbitMQ.
- Ép cấu hình giống nhau (ghi vào report knobs): một container RabbitMQ (image pin giống scenario Aster), queue durable, message persistent, publisher confirms **bật**, prefetch = 64, consumer concurrency = 16, producers = 16, payload 512 B (body sau serialize, R30-1), N = 100 000, warmup theo thời gian ≥ 10 s hoặc tới khi ổn định ±10% (R30-9), **≥ 5 lần lặp**, cùng giới hạn CPU/RAM container (ADR-025). Retry tắt. Topology **khai báo trước, giống hệt nhau, tắt auto-provision** (R30-3).
- Đúng đắn: dùng `LoadCorrectnessTracker` sẵn có qua driver trung lập (thiếu ⇒ FAILED; trùng được đếm và báo).
- Mỗi (framework, lần lặp) một process + container broker mới; thứ tự **ngẫu nhiên với seed cố định**, ghi vào report (R30-9).

### 2.6 Cửa sổ đo bổ sung
Chạy sau khi W4c merge, máy rảnh, keep-awake, `dotnet build-server shutdown`; BDN DefaultJob; load ≥ 5 lần lặp. Report: `docs/benchmarks/report-p10.md` mục "Messaging" + bảng khác biệt ngữ nghĩa. Quy tắc kết luận: BDN chỉ gọi "nhanh hơn" khi khoảng Mean ± Error không chồng; load chỉ gọi "nhanh hơn" khi khoảng min–max của ≥ 5 lần **không chồng**, ngược lại ghi "không khác biệt có ý nghĩa". Mọi kết luận gắn nhãn "một máy + Docker".
- BDN B1/B2: mỗi framework là **lớp benchmark riêng** (mỗi lớp một host trong `GlobalSetup`), để BDN chạy mỗi framework trong process riêng — không dựng 3 host chung một process.

## 3. Lane (W4c, tối đa 2 song song)
| Wave | Lane | Sở hữu |
|---|---|---|
| 1 | `w4c-newtonsoft` (đang chạy) | package mở rộng Newtonsoft (ADR-031) |
| 1 | `w4c-bench-messaging` | `tests/Benchmarks/Aster.Benchmarks.Messaging/**`, CPM dòng MassTransit.RabbitMQ/WolverineFx.RabbitMQ (chỉ bench/load), `eng/scripts/bench.ps1`, architecture allow-list cho project bench mới; A1–A3, B1–B2 (A4 Newtonsoft case thêm sau khi w4c-newtonsoft merge — case STJ làm ngay) |
| 2 | `w4c-load-compare` | `tests/Load/Aster.LoadHarness/Scenarios/Comparison/**`, đăng ký scenario, `eng/scripts/load.ps1` nếu cần; C1–C2; **và** A4 case Newtonsoft trong `Aster.Benchmarks.Messaging` (sau khi w4c-newtonsoft merge) |

## 4. Kiểm chứng mỗi lane
Build 0 warning; architecture 3 TFM (MassTransit/Wolverine chỉ ở bench/load); `--verify-parity` của project mới xanh; BDN `--job dry` chạy hết; load `-Smoke` cho scenario mới (container dọn sạch, không tắt Ryuk).

## 5. Rủi ro
- Không công bằng do mặc định khác nhau ⇒ fairness assert + bảng ngữ nghĩa; công bố cấu hình đầy đủ.
- Wolverine codegen lúc khởi động làm méo số ⇒ host dựng trong GlobalSetup, warmup BDN; cold start không thuộc ADR này.
- MassTransit InMemory transport không phải "production transport" ⇒ ghi nhãn.
- License: MassTransit 8 Apache-2.0, guard chặn v9+.

## R2 — Amendment (2026-12-03, ruling R10-25)
- R30-6 áp dụng cho suite **async có latch** (A1, A2, B1, B2): `InvocationCount`/`UnrollFactor` tường minh + `[IterationCleanup]`.
- Suite **đồng bộ ngắn** (A3, A4) **không** gắn `[InvocationCount]`/`[IterationSetup]`/`[IterationCleanup]`; BenchmarkDotNet tự chọn số lần gọi. Lý do: với op < 1 µs, InvocationCount cố định làm iteration chỉ vài ms, warmup không đủ để tiered JIT/PGO promote ⇒ số đo bị đội và tách hai cụm (StdDev 50–80%). `MessagingParity` cưỡng chế quy tắc này. A4 có `Baseline_StjDirect` (STJ source-gen gọi trực tiếp) làm đối chứng.
- Số liệu báo cáo lấy từ DefaultJob trong cửa sổ đo, không dùng ShortRun.
