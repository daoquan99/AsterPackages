# ASTER — PRD Pha 6–9 (+ hiệu năng, source generator)

Nguồn sự thật: `ASTER-Technical-Blueprint-v1.md` §5, §6, §7, §8.3, §9.4, §10–§12, §14 (Pha 6–9), §15, §18.
Bổ sung cho [prd.md](prd.md). Thiết kế đóng băng: [tech-design-p6-p9.md](tech-design-p6-p9.md). Test: [test-plan-p6-p9.md](test-plan-p6-p9.md). Wave: [tasks-p6-p9.md](tasks-p6-p9.md).
Hợp đồng đã đóng băng trước đó vẫn có hiệu lực: `tech-design.md` §8, `tech-design-p4-p5.md` §6, ADR-015, ADR-016.

## 1. Quyết định của người dùng (cố định)

| # | Quyết định |
|---|---|
| U1 | Làm **toàn bộ** Pha 6, 7, 8, 9. |
| U2 | Transport thứ hai ở Pha 7 là **Kafka** (`Confluent.Kafka` 2.16.0, `Testcontainers.Kafka` 4.17.0). |
| U3 | Hiệu năng nằm trong phạm vi: hot path pipeline Mediator, inline map lồng trong Mapping, `Aster.Mediator.SourceGenerator`, `Aster.Mapping.SourceGenerator` (Roslyn incremental, `netstandard2.0`, `Microsoft.CodeAnalysis.CSharp` 4.14.0). |
| U4 | Benchmark so sánh với MediatR 12.5.0, AutoMapper 14.0.0, Mediator (martinothamar) 3.0.2, Riok.Mapperly 4.3.1. Các package này **chỉ** được có trong project benchmark. |
| U5 | Pha 9: chuẩn bị workflow ký/phát hành/SBOM và site tài liệu **dưới dạng file**. Chạy SBOM và build docs ở máy local. **Không** push, **không** ký thật, **không** publish. |
| U6 | Sửa Known limitation #1 (`AlreadyClosedException` mức channel bị coi là "unavailable") và #6 (so DataSource dạng chuỗi) ngay trong Pha 6. |

## 2. Đối chiếu khoảng trống với blueprint

### Pha 6 — Reliability & observability (blueprint §7, §11, §14 Pha 6)

| Blueprint yêu cầu | Hiện trạng (HEAD) | Cần giao |
|---|---|---|
| `IRetryPolicy`, `IRedeliveryPolicy`, `IErrorClassifier`, `DeadLetterOptions` | Chưa có. Lỗi consumer bị dead-letter ngay. | API công khai và hành vi trong [tech-design §2](tech-design-p6-p9.md). |
| Retry tức thì trong pipeline, có giới hạn chặt | Chưa có | Vòng retry trong runtime, mỗi lần thử một DI scope mới (inbox transaction mới). |
| Exponential backoff + jitter | Chỉ có trong outbox dispatcher | `ExponentialBackoffRetryPolicy` dùng chung công thức. |
| Redelivery trễ cho RabbitMQ, không dùng plugin, topology tất định và idempotent | Chưa có | Mỗi interval một retry queue quorum có TTL, dead-letter về queue chính qua exchange `aster.redelivery`. **Args của queue chính giữ nguyên.** |
| Redelivery trễ cho InMemory | Chưa có | Hẹn giờ qua `TimeProvider`, không bền vững. |
| Hook công cụ DLQ | InMemory có `GetDeadLetters` | `IDeadLetterObserver` cùng `IDeadLetterAdmin` (Inspect/Requeue) chung mọi transport. |
| Dịch vụ dọn dẹp | Đã có store, chưa có hosted service | `AddAsterMessagingCleanup`, **tắt mặc định**. |
| ActivitySource, Meter, log có cấu trúc | Chỉ có log | Instrumentation trong core (chỉ dùng BCL) và package `Aster.Messaging.OpenTelemetry`. |
| Health checks | Chưa có | Package `Aster.Messaging.HealthChecks` (ADR-018). |
| Exit: lỗi tạm thời/vĩnh viễn có tài liệu; không requeue tức thì vô hạn; không log payload; metric không có nhãn cardinality cao | — | Kiểm bằng test và meta-test (xem test-plan). |
| Limitation #1, #6 | Ghi trong README | Sửa (tech-design §2.9). |

### Pha 7 — Kafka

| Yêu cầu | Cần giao |
|---|---|
| Cùng bộ contract test transport, khác biệt ngữ nghĩa có tài liệu | `KafkaTransportContractTests : TransportContractTests` chạy trên container thật, whitelist skip có lý do (tech-design §3.8). |
| Khai báo capability trung thực | Thứ tự theo partition. Không có DLQ native nên ASTER dùng topic DLQ riêng. Redelivery trễ: **không hỗ trợ** ở v1. Request/reply: không hỗ trợ ở v1. |
| Commit offset = ack | Lưu offset sau khi xử lý xong hoặc sau khi DLQ được xác nhận. At-least-once. |
| Recovery, TLS/SASL, không lộ secret | tech-design §3.6. |

### Pha 8 — Advanced messaging

| Yêu cầu | Cần giao | Ghi chú |
|---|---|---|
| Broker request/reply `IRequestClient<TReq,TResp>` (§5.7) | RabbitMQ và InMemory. Kafka không hỗ trợ (lỗi lúc start). | Timeout không rollback thao tác từ xa. Response đến muộn bị bỏ và được đếm. |
| Abstraction scheduling / delayed delivery | `OutboxPublishOptions.NotBefore` + `IOutboxAdmin.CancelScheduled` | Bền vững, có transaction, trung lập transport (ADR-020). Capability `DelayedDelivery` của RabbitMQ/Kafka vẫn là `false`. |
| Lưu trữ và điều phối saga | API state machine tối thiểu, store EF Core/SQL Server có `rowversion`, store InMemory | ADR-021 |
| Source generator đăng ký consumer "nếu có lý do" | **Không làm.** Đăng ký chỉ dùng reflection lúc startup, không nằm trên hot path. | ADR-022 |
| Công cụ replay vận hành | `IOutboxAdmin.Replay` (delivery bị dead-letter → Pending) và `IDeadLetterAdmin.Requeue` | |

### Hiệu năng (U3/U4, blueprint §8.3, §9.4, §12)

| Hạng mục | Cần giao |
|---|---|
| Mediator hot path | Mỗi lần `Send` có N behavior chỉ cấp phát **1 + N** đối tượng (một invocation và một delegate cho mỗi tầng), thay cho 2 + 2N closure/delegate hiện nay. Đường 0 behavior không cấp phát gì ngoài handler/Task. |
| Mapping lồng | Map lồng **không đệ quy** được inline vào expression cha, giới hạn bởi ngân sách node. Map đệ quy giữ cách gọi qua slot. Ngữ nghĩa `MaxDepth` giữ nguyên. |
| `Aster.Mediator.SourceGenerator` | Sinh module đăng ký cho mỗi assembly và factory dispatcher không dùng reflection. Tự cắm vào `RegisterServicesFromAssembly`. |
| `Aster.Mapping.SourceGenerator` | Partial method kiểu attribute, áp đúng bảng quy tắc của runtime. Đăng ký vào `MappingConfiguration` bằng `AddGeneratedMap`. |
| Benchmark so sánh | Project riêng `tests/Benchmarks/Aster.Benchmarks.Comparison`, báo cáo có môi trường chạy. |

### Pha 9 — Hardening 1.0 (§14 Pha 9, §15, §18)

| Hạng mục | Cần giao (chỉ file, không chạy remote) |
|---|---|
| API review + baseline tương thích | Chuyển `PublicAPI.Unshipped` → `Shipped` ở `1.0.0-rc.1`. Thêm checklist API review. Bật baseline package validation **sau lần publish đầu** (không có package gốc để so). |
| Ký package + SBOM | Workflow ký chỉ có placeholder. SBOM qua Microsoft.Sbom (`sbom-tool`) chạy local. |
| Pipeline phát hành NuGet | `release.yml` chạy bằng `workflow_dispatch`, dùng environment `nuget-release` có reviewer bắt buộc, secret chỉ tham chiếu theo tên. |
| Site tài liệu | DocFX `docs/site/`, build local. |
| Hướng dẫn migration, checklist security review, báo cáo benchmark, chính sách hỗ trợ | File Markdown trong `docs/`. |

## 3. Điểm mơ hồ và mặc định an toàn đã chọn

| # | Điểm mơ hồ | Mặc định an toàn (Giả định đã tự chốt) |
|---|---|---|
| A1 | Lỗi không rõ loại là tạm thời hay vĩnh viễn? | **Tạm thời** (được retry trong giới hạn `MaxRetryBudget`). Vĩnh viễn: `MessageRejectedException`, `ArgumentException`, `FormatException`, `InvalidCastException`, `NotSupportedException`, `NotImplementedException`, `JsonException`, `SagaEventNotAllowedException`, `SagaDataTooLargeException`, `MessagingConfigurationException`, `UnsupportedTransportCapabilityException`. |
| A2 | Có bật retry/redelivery mặc định không? | **Không.** `MaxAttempts = 1`, `Intervals = []`. Hành vi Pha 3–5 giữ nguyên trừ khi người dùng cấu hình. |
| A3 | Jitter cho redelivery RabbitMQ | Không áp (TTL ở mức queue là tất định). Jitter chỉ áp cho retry tức thì. Có ghi trong bảng capability. |
| A4 | Kafka có delayed redelivery? | Không ở v1. Cấu hình `Redelivery` trên endpoint Kafka gây `UnsupportedTransportCapabilityException` lúc start. |
| A5 | Ảnh Kafka | `confluentinc/cp-kafka:7.9.0` (KRaft, Kafka 3.9). Testcontainers.Kafka hỗ trợ tốt nhất. |
| A6 | Phạm vi scheduling | Qua outbox (`NotBefore`), không có scheduler riêng cho transport. |
| A7 | Fault response cho request/reply | Không có ở v1. Bên gọi nhận `RequestTimeoutException`. Consumer lỗi đi đường dead-letter bình thường. |
| A8 | Sự kiện saga không mong đợi | Mặc định `Fault` (dead-letter). Có thể đổi thành `Ignore` theo từng event. |
| A9 | Version sau Pha 9 | `1.0.0-rc.1`. API được baseline trong `PublicAPI.Shipped.txt`. Không publish. |
| A10 | Phiên bản tool (`sbom-tool`, `docfx`) | Pin bản stable mới nhất tìm được lúc triển khai, ghi vào `.config/dotnet-tools.json` và CHANGELOG. Không dùng prerelease. |
| A11 | Metric outbox pending (gauge cần I/O) | Dispatcher làm mới snapshot theo `StatisticsInterval` (mặc định 30 s, `TimeSpan.Zero` = tắt). Callback của gauge không bao giờ chạm DB. |
| A12 | SDK tối thiểu cho generator | Roslyn 4.14, tức .NET SDK 9.0.300+ / VS 17.14+. Mọi SDK của .NET 10/11 đều đáp ứng. Có ghi trong README. |
| A13 | AutoMapper 14.0.0 bị NuGetAudit cảnh báo (nếu có) | Chỉ `NuGetAuditSuppress` theo URL advisory trong project Comparison, kèm lý do "chỉ dùng cho benchmark, input tin cậy, không ship". Không suppress toàn repo. |
| A14 | Kiểm tra DataSource (#6) khi chuỗi khác nhau | Probe `SERVERPROPERTY('ServerName')` + `DB_NAME()` qua kết nối thật. Probe không kết nối được thì **fail closed**. Error message không chứa tên server/DB. |
| A15 | Peek DLQ trên RabbitMQ (AMQP không peek được mà không phá huỷ) | "Inspect" làm theo kiểu xoay vòng: get → republish lên cuối DLQ (có confirm) → ack. Có thể làm đổi thứ tự và có thể nhân bản khi crash. Ghi rõ trong tài liệu. |
| A16 | Tên khớp ignore-case trong Mapping | Chỉ fold chữ cái ASCII (runtime + generator); non-ASCII phải trùng chính xác (R1.8). Enum alias: tên khai báo đầu tiên thắng. |
| A17 | Lỗi DLQ Kafka không retry được | Gửi bản rút gọn không body (liveness); nếu vẫn lỗi ⇒ chặn partition + Unhealthy (không mất) (R1.5). |
| A18 | Budget retry tức thì | `MaxRetryBudget = 15 phút` (< `consumer_timeout` 30 phút của RabbitMQ). |
| A19 | Saga và tenant | Lưu `TenantId` lúc tạo; mismatch ⇒ rejected (kiểm tra nhất quán, không phải authorization). Endpoint saga mặc định `MaxAttempts ≥ 5`. |

## 4. Tiêu chí chấp nhận (AC)

### Pha 6
- AC6.1 Chưa cấu hình retry/redelivery: mọi test contract và integration của Pha 3–5 vẫn xanh, không sửa oracle — cưỡng chế bằng `FrozenPhase35Tests_Unchanged` (SHA-256 các file test Pha 3–5 trong `eng/frozen-tests.sha256`, chỉ được thêm file mới).
- AC6.2 `Retry.MaxAttempts = 3` với lỗi tạm thời: consumer chạy đúng 3 lần, mỗi lần một DI scope **khác nhau** rồi mới dead-letter. Lỗi vĩnh viễn chỉ chạy 1 lần.
- AC6.3 Redelivery RabbitMQ `[2s, 5s]`: message trở lại endpoint sau ≥ TTL, `RedeliveryCount` là 1 rồi 2, giữ nguyên `MessageId`. Sau khi hết interval thì vào DLQ. Args của queue chính khớp từng byte với Pha 4. Khai báo lặp lại không gây 406.
- AC6.4 Không bao giờ requeue tức thì sau lỗi handler, đo bằng đếm sentinel.
- AC6.5 Redelivery InMemory tất định qua `FakeTimeProvider`.
- AC6.6 `IDeadLetterAdmin.Requeue` chuyển N message từ DLQ về endpoint, reset redelivery count, giữ `MessageId`. Gọi với endpoint không có trong topology → `ArgumentException`.
- AC6.7 Cleanup hosted service tắt mặc định. Khi bật, không bao giờ xoá Pending/Leased/DeadLettered (test với SQL thật).
- AC6.8 Có span `publish`/`send`/`process`/`outbox dispatch` cha-con đúng qua broker thật. Ràng buộc cardinality chỉ áp cho **metric**: meta-test xác nhận mọi **khoá và giá trị** tag metric thuộc tập hữu hạn (topology/registry/hằng `_unknown`, `_other`, `_OTHER`, `aster.reply`), kể cả khi message bị giả mạo `MessageType`. Span được mang định danh (`messaging.message.id`) nhưng không payload/tenant/header user. Không baggage.
- AC6.9 Health check báo Unhealthy khi bus chưa start hoặc transport bị Faulted, báo Degraded khi outbox backlog vượt ngưỡng.
- AC6.10 #1: user có quyền configure nhưng không có quyền write → publish lỗi `MessagingException` (không phải `TransportUnavailableException`). Dispatcher dead-letter delivery sau `MaxAttempts`.
- AC6.11 #6: `Server=localhost` cho store và `Server=.` cho DbContext trỏ cùng instance → start thành công. Hai DB khác nhau → fail, message không chứa tên.

### Pha 7
- AC7.1 Kafka pass contract suite, chỉ skip các test trong whitelist §3.8 và meta-test whitelist phải xanh.
- AC7.2 Crash sau khi xử lý nhưng trước khi commit offset → message được giao lại (duplicate), inbox chặn được.
- AC7.3 Lỗi handler → message vào topic `<endpoint>.dead-letter` có header lý do. Offset chỉ được commit sau khi DLQ được ack.
- AC7.4 Thứ tự theo `PartitionKey` được giữ dù `ConcurrentMessageLimit = 4`.
- AC7.5 Broker dừng rồi chạy lại → publish/consume tiếp tục. Log và exception không chứa SASL password.

### Pha 8
- AC8.1 Request/reply RabbitMQ + InMemory: có phản hồi; quá hạn → `RequestTimeoutException`; huỷ → OCE; phản hồi đến muộn bị bỏ và được đếm; reply-to ngoài tiền tố `aster.reply.` → `Respond` ném lỗi; response chỉ được gửi sau khi pipeline/inbox commit thành công (đúng một lần cho attempt thành công); sau `close_all_connections` request/reply vẫn hoạt động (auto-recovery) hoặc fail nhanh (không auto-recovery).
- AC8.2 `NotBefore` khiến dispatcher không claim trước thời điểm đó. `CancelScheduled` chỉ thành công khi mọi delivery còn Pending.
- AC8.3 Saga: hai message đồng thời cùng correlation → không mất cập nhật (rowversion, retry; đúng một xung đột quan sát được với barrier). Hai event start song song → đúng 1 instance. Cùng correlation khác `TenantId` → rejected.
- AC8.4 `IOutboxAdmin.Replay` đưa delivery DeadLettered về Pending, `AttemptCount = 0`, không đụng các trạng thái khác.

### Hiệu năng
- AC-P1 (R1/Q4, theo byte) `MediatorAllocationBudgetTests`: `(bytes(N=2) − bytes(N=0))/op ≤ 184 B` (+10% dung sai) trên net10 x64; benchmark `MemoryDiagnoser` so với **baseline chụp ở W0** (raw + commit SHA) trong báo cáo.
- AC-P2 Mapping lồng 3 tầng không đệ quy: compile counter không đổi, kết quả giống hệt bản trước, thông lượng tăng theo đo đạc (không cam kết con số).
- AC-P3 Bộ parity: đường generated ≡ đường runtime trên mọi fixture (kết quả, kiểu exception, message).
- AC-P4 Diagnostic generator có snapshot test cho từng ID.
- AC-P5 Báo cáo benchmark so sánh có môi trường đầy đủ (CPU, OS, runtime, SDK, version BDN, job) và không kết luận vượt quá dữ liệu.

### Pha 9
- AC9.1 `PublicAPI.Shipped.txt` chứa toàn bộ API, `Unshipped` rỗng (chỉ còn `#nullable enable`) — kiểm khi build với `-p:AsterReleaseBuild=true`. Build xanh.
- AC9.2 SBOM SPDX 2.2 sinh được ở local cho mọi `.nupkg` (bằng chứng: đường dẫn `manifest.spdx.json`).
- AC9.3 `docfx build docs/site/docfx.json` thành công ở local, cảnh báo xử lý như lỗi đối với link hỏng.
- AC9.4 Workflow `release.yml` / `sign.yml` không chứa secret literal. Mọi job publish cần `workflow_dispatch` và environment được bảo vệ. Lint YAML bằng `actionlint` nếu có, không có thì ghi **Not run**.
- AC9.5 README known limitations cập nhật, không claim exactly-once, `net8.0` ghi rõ compatibility-only.


## 5. Ngoài phạm vi
- Azure Service Bus. Retry topic có hẹn giờ cho Kafka. Kafka transactions/EOS. Dashboard. Trình thiết kế saga. Saga timeout tích hợp sẵn (dùng `NotBefore` thay thế). Source generator đăng ký consumer. `IQueryable` projection. Ký và publish thật. **Hoãn (R1/QA-P2):** benchmark throughput RabbitMQ publisher/consumer, SQL claim nhiều worker và backlog recovery của blueprint §12 — ghi Known limitation, không claim hiệu năng broker/SQL.
