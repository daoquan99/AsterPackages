# ASTER — Tech Design Pha 10 (`1.0.0-rc.2`): benchmark, throughput, PostgreSQL, MongoDB, Redis

Tài liệu này bổ sung cho [tech-design-p6-p9.md](tech-design-p6-p9.md); §R1 và §R2 của tài liệu đó vẫn có hiệu lực. Các ADR liên quan: [024](../../adr/ADR-024-benchmark-competitors-and-methodology.md), [025](../../adr/ADR-025-load-harness.md), [026](../../adr/ADR-026-throughput-capabilities.md), [027](../../adr/ADR-027-postgresql-persistence.md), [028](../../adr/ADR-028-mongodb-persistence.md), [029](../../adr/ADR-029-redis-streams-transport.md), [041](../../adr/ADR-041-outbox-kafka-throughput.md).

Quy ước:
- Mọi chữ ký trong tài liệu này là **hợp đồng đóng băng**. Muốn đổi phải có ADR và Coordinator duyệt.
- API của `rc.1` đã nằm trong `PublicAPI.Shipped.txt`. Mọi bổ sung chỉ được **additive** và ghi vào `PublicAPI.Unshipped.txt`.
- **Không thêm member vào interface đã ship.** Muốn mở rộng thì dùng interface capability mới (NIT17).
- Namespace được ghi ở đầu mỗi khối code. `/* … */` là ràng buộc hoặc hành vi.

## §R1. [ruling] Coordinator, vòng phản biện 1 (security). **Ưu tiên §R1 > thân bài**
- **R10-1 (P1, thứ tự khi lỗi).** Trong một key lane `(T, PartitionKey)`, item lỗi bị reschedule/dead-letter/release. Mọi item **chưa bắt đầu** còn lại của lane đó bị **release mà không tính attempt** (outcome `released`).
  - Với chunk native, kích thước chunk tối đa bằng `TransportBatch.MaxItems` (`1000`, refinement [ADR-041](../../adr/ADR-041-outbox-kafka-throughput.md)); item đã phát thì không thu hồi được. Khi một item lỗi reschedule giữa chunk, các item cùng `PartitionKey` phía sau **trong cùng chunk** vẫn có thể publish (phạm vi ảnh hưởng tăng từ `≤ C − 1` lên `≤ chunk`), còn các item cùng key nằm ở **chunk sau** bị release không tính attempt.
  - Bảo đảm thứ tự chỉ áp dụng cho **một chuỗi thành công liên tiếp**. Nội dung này phải có trong log 3060, `high-throughput.md`, `11-tai-cao.md`, XML doc `OutboxDispatcherOptions.MaxPublishConcurrency` và ADR-026 §3 / ADR-041.
  - Test: `Dispatcher_SamePartitionKey_FailureMidLane_RestReleased`.
- **R10-2 (P1, Mongo CheckFirst).** Truy vấn kiểm tra chạy với `ReadConcern.Majority` và `ReadPreference.Primary`, không cần session. Tránh được trường hợp đọc thấy bản ghi inbox chưa majority-commit rồi sau đó bị rollback.
  - Test: `Inbox_CheckFirst_Mongo_UsesMajorityPrimary` (dùng `CommandStartedEvent` để kiểm `readConcern.level == "majority"`), `Inbox_CheckFirst_Mongo_RaceBothPass_InsertDecides`.
- **R10-3 (P1, Redis DELCONSUMER).** Việc kiểm pending và xoá consumer được làm trong **một Lua script**: `XPENDING key group - + 1 consumer` trả rỗng thì mới `XGROUP DELCONSUMER`. Mỗi lần gọi script chỉ chạm một key.
  - Test: `Redis_DelConsumer_AtomicWithPendingCheck`.
- **R10-4 (P1, Redis prefetch).** Heartbeat làm mới **mọi id mình sở hữu mà chưa ACK**, gồm cả id đang nằm trong buffer prefetch lẫn id đang được xử lý. Cách làm: chạy `XCLAIM <s> <g> <me> 0 <id…> JUSTID` theo lô (≤ 100 id mỗi lệnh), mỗi `HeartbeatGranularity`.
  - Định nghĩa: `HeartbeatGranularity = ClaimIdleTime / 3` (hằng nội bộ).
  - Kiểm chéo lúc Start: `ClaimIdleTime ≥ 5 s` và `ClaimInterval ≤ ClaimIdleTime / 2`.
  - Lưu ý cần ghi doc: `XCLAIM` với min-idle 0 có thể giành lại một id vừa bị consumer khác `XAUTOCLAIM`. Rủi ro này được chấp nhận vì nó chỉ gây trùng lặp, và heartbeat chỉ chạy cho id mà mình vẫn đang thấy trong PEL của mình.
  - Heartbeat **vẫn tiếp tục** trong lúc retry ghi DLQ bị chặn.
  - Test: `Redis_PrefetchedNotStarted_NotStolen`.
- **R10-5 (P1, Redis eviction).** Lúc Start, đọc `INFO memory`. Nếu `maxmemory_policy ≠ noeviction` thì ghi Warning 2802 và health chuyển `Degraded` (`"eviction-policy-unsafe"`).
  - Doc ghi rõ: stream có group bị bỏ rơi (orphan) sẽ chặn trim, nên phải xoá group bằng tay.
  - Test: `Redis_EvictionPolicy_NotNoEviction_Warns`.
- **R10-6 (P1, RabbitMQ I2).** Spike S4 và integration test phải chứng minh kết quả đúng tại **từng index**. Return được tạo bằng Send tới queue không tồn tại; nack được tạo bằng queue có `x-max-length=1` + `x-overflow=reject-publish`.
  - Khi một batch timeout: **đóng hoặc reset channel trước khi nhả `slot.Gate`**. Các item chưa có kết quả nhận lỗi timeout và được xử lý như `TransportUnavailable`.
  - Test: `RabbitMq_PublishBatch_NackAndReturnAtKnownIndexes_Exact`, `RabbitMq_PublishBatch_Timeout_ChannelResetBeforeGateRelease`.
- **R10-7 (P1, tách package NGAY, W0).** Package mới `Aster.Messaging.Persistence` (provider-neutral, §0.1) chứa `OutboxDispatcher`, `OutboxDispatcherOptions`, telemetry/log của dispatcher, và extension mới `AsterOutboxDispatcherServiceCollectionExtensions.AddAsterOutboxDispatcher` (namespace `Microsoft.Extensions.DependencyInjection`).
  - EFCore tham chiếu package mới và dùng `[TypeForwardedTo(typeof(OutboxDispatcherOptions))]`. Type giữ nguyên namespace `…EntityFrameworkCore` để giữ tương thích binary.
  - **Xoá hẳn** `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` khỏi EFCore. Không để shim cùng chữ ký vì sẽ gây lỗi CS0121. PublicAPI ghi `*REMOVED*`. Code nguồn của người dùng vẫn compile (EFCore kéo theo package mới), nhưng binary đã compile thì bị phá (đã ghi CHANGELOG "Changed" và mục rc.1→rc.2 trong migration-guide).
  - Telemetry: dispatcher tạo `Meter`/`ActivitySource` `Aster.Messaging.Persistence` riêng (tên instrument không đổi); EFCore giữ instance riêng cho inbox/cleanup/saga; **không dùng IVT** giữa hai package. EventId của dispatcher giữ nguyên.
  - Allow-list: Mongo **cấm** tham chiếu EFCore.
  - Đây là task W0 của Coordinator (thực hiện bằng agy), phải xong trước W2.
- **R10-8 (P2, lease).** `safetyMargin = max(1 s, 10% × LeaseDuration)`. `elapsed` được tính từ timestamp lấy **trước** khi gọi `Claim`.
- **R10-9 (P2).** `C > 1` chỉ có hiệu lực khi store implement `IOutboxBatchStore`. Nếu không, ghi Warning 3063 rồi chạy với `C = 1`. Câu XML doc "concurrent-safe" chỉ được thêm vào **`IOutboxBatchStore`**, không thêm vào `IOutboxStore`.
- **R10-10 (P2, dialect).**
  - Model thiếu annotation thì coi là `SqlServer`.
  - Validator kiểm tra mọi `DbContext` có outbox, inbox **và** saga, dựa trên `context.Model` lúc chạy.
  - Thêm test `Migration_NoPendingModelChanges` cho cả 3 TFM, cả PostgreSQL lẫn SQL Server. R9 khẳng định `HasPendingModelChanges() == false` trên schema context của SQL Server.
  - Ghi doc: snapshot có thể có thêm một dòng annotation, và điều đó vô hại.
- **R10-11 (P2, PostgreSQL).**
  - Tên schema/identifier tối đa 63 byte, vượt thì ném `ArgumentException`.
  - Validator ghi Warning 3504 khi connection string của `DbContext` người dùng **không** đặt `Include Error Detail=false`.
- **R10-12 (P2, Mongo).**
  - Mọi phép so sánh với "now" dùng `$expr` + `$$NOW`; **bỏ** `hello.localTime`.
  - Công thức mất lease thống nhất là `find({_id ∈ ids, leaseToken ≠ token})`. Ghi đè §6.3 và ADR-028.
  - Doc `transactionLifetimeLimitSeconds` (mặc định 60 s): consumer có inbox Mongo phải xong trong thời hạn đó, vì `AttemptTimeout` khuyến nghị ≤ 50 s.
- **R10-13 (P2, Redis).**
  - `ConfigurationOptions.BacklogPolicy = FailFast`.
  - `EndPoints` từ chối mọi ký tự `=` hoặc option.
  - Tên contract/endpoint chứa `{` hoặc `}` thì ném `MessagingConfigurationException`.
- **R10-14 (P2, Kafka).** Lỗi deny-list nêu tên property có kiểu thay thế, ví dụ "use KafkaTransport.ProducerLinger". Test assert nội dung message. Migration guide có đoạn code before/after.
- **R10-15 (P2, test).**
  - `AdvanceDbClockAsync` **không chờ**: đặt `NextAttemptAtUtc` trực tiếp.
  - Idle trên Redis được giả lập bằng `XCLAIM … IDLE <ms>`.
  - Negative cache được kiểm bằng `FakeTimeProvider`.
  - Seam `internal DbTransactionInterceptor` (EFCore test hook) dùng cho `Inbox_CheckFirst_Duplicate_NoTransactionOpened`.
- **R10-16 (P2, đo).**
  - Lần chạy "after" pin commit của harness và ghi đúng giá trị các knob (`C`, `outbox-batch`, `batch-size`, `linger`, `compression`).
  - **Không bao giờ** tắt Ryuk.
  - Container được dispose trong `finally`, kể cả khi dừng do `--max-duration` hoặc Ctrl+C.
- **R10-17 (P1, Coordinator ruling sau vòng phản biện 2, 01/12) — tách package không được phá test đóng băng.**
  1. `OutboxDispatcher` (internal) giữ nguyên namespace `Aster.Messaging.Persistence.EntityFrameworkCore` và constructor 7 tham số của rc.1. Phụ thuộc mới chỉ thêm qua tham số tuỳ chọn, overload, hoặc resolve từ DI.
  2. csproj của `Aster.Messaging.Persistence` cấp `InternalsVisibleTo` cho `Aster.Messaging.Persistence.SqlServer.IntegrationTests` và project unit test tương ứng; mọi chỗ trong tài liệu nói IVT "từ EFCore" cho dispatcher được hiểu là "từ `Aster.Messaging.Persistence`".
  3. Type internal phía dispatcher đổi tên duy nhất (vd. `OutboxDispatcherTelemetry`, `OutboxDispatcherLog`) để không có full name trùng giữa hai assembly (tránh CS0433). `Telemetry.Enabled=false` phải tắt cả Meter/ActivitySource của hai package.
  4. W0 sở hữu việc cập nhật `Phase6PersistenceUnitTests.cs` (không đóng băng).
  5. Cổng W0 trước W2: build `SqlServer.IntegrationTests` trên 3 TFM, `FrozenPhase35Tests_Unchanged` xanh, chạy `OutboxDispatcherTests`, `CleanupAndSecretsTests`, `EndToEndRabbitMqTests` với Docker.
  - PublicAPI: các dòng `OutboxDispatcherOptions` trong `Shipped` của EFCore đánh dấu `*REMOVED*` (kèm `[TypeForwardedTo]`), thêm vào `Unshipped` của package mới.
  - R10-5 bổ sung: nếu `INFO` bị đổi tên/tắt (Redis managed) ⇒ health Degraded với lý do `eviction-policy-unknown`; không bao giờ fail Start.
- **R10-18 (spike S2/S6, 01/12).** (a) Benchmark Wolverine thêm `WolverineFx.RuntimeCompilation` 6.67.0 (chỉ project benchmark `Frameworks`, MIT). (b) Redis: **không** bật `AllowAdmin` trên multiplexer của transport. Probe `maxmemory_policy` dùng một kết nối riêng ngắn hạn có `AllowAdmin = true` (cùng endpoint/TLS/credential, không log), dispose ngay sau `INFO memory`; lỗi/không được phép ⇒ Degraded `eviction-policy-unknown` (R10-5). Thêm test `Redis_EvictionProbe_UsesSeparateShortLivedAdminConnection`.
- **R10-19 (review W0 scaffold, 01/12).** (a) Lane chỉ đọc tech-design/ADR làm nguồn sự thật, **không** dựa vào handoff W0 (tên type trong đó sai). (b) Gỡ `Mapster.DependencyInjection` khỏi CPM và csproj (không dùng) — lane `w1-bench-mapping` được sửa `Directory.Packages.props` và csproj Comparison/ColdStart cho việc này. (c) Chấp nhận `WolverineFx.RuntimeCompilation` trong `ColdStart` (cần cho case Wolverine). (d) `ColdStart/Program.cs`: bỏ `DOTNET_ReadyToRun=0` (chỉ app không R2R, framework giữ R2R) — lane `w1-bench-mediator` sở hữu dòng này. (e) `w1-bench-mediator` khôi phục `MediatorComparisonBenchmarks.cs` theo §2.1. (f) Test scaffold kiểu assert `NotImplementedException` được xoá/thay khi lane implement (không tính là "bớt test" theo §11). (g) Setter Kafka phải chặn khoảng + deny-list R10-14 ở W2; Redis/PG thay auto-property bằng property có guard (không giữ song song) ở W3. (h) `MapsterGenerated_HeaderMatchesCpm` phải fail khi không có file `*.g.cs` sau W1.
- **R10-20 (review W1 mapping, 01/12).** `MappingCollection1000Benchmarks` dùng DTO bọc chứa `List` 1000 phần tử (giống nhau cho mọi thư viện) thay cho `List<Src>` cấp cao nhất ở §2.3 — chấp nhận; báo cáo W4 phải ghi chú thích lệch này.

## 0. Package, phụ thuộc, CPM, kiến trúc

### 0.1 Package mới (`src/Messaging/…`, net8.0;net10.0;net11.0, packable, PublicApiAnalyzers)
| Package | ProjectReference | NuGet runtime |
|---|---|---|
| `Aster.Messaging.Persistence` (R10-7, tách ở W0) | Aster.Messaging, Persistence.Abstractions | M.E.Hosting.Abstractions, M.E.Logging.Abstractions, M.E.Options |
| `Aster.Messaging.Persistence.PostgreSql` | Persistence.Abstractions, Persistence.EFCore | `Npgsql.EntityFrameworkCore.PostgreSQL` `$(AsterNpgsqlEfVersion)` (8.0.11 / 10.0.4 / 11.0.0) |
| `Aster.Messaging.Persistence.MongoDb` | Aster.Messaging, Persistence.Abstractions, **Aster.Messaging.Persistence** (không EFCore) | `MongoDB.Driver` 3.14.1, M.E.Logging.Abstractions, M.E.Hosting.Abstractions, M.E.Options |
| `Aster.Messaging.Transport.Redis` | Messaging.Abstractions, Transport.Abstractions | `StackExchange.Redis` 3.4.35, M.E.Logging.Abstractions |

Không package nào đang có nhận thêm phụ thuộc NuGet mới.

### 0.2 Project test/bench mới (không packable)
| Project | TFM | Ghi chú |
|---|---|---|
| `tests/Shared/Aster.Messaging.Persistence.ConformanceTests` | net8;net10;net11 | lib (`IsTestProject=false`), chứa các lớp test xUnit **abstract** (§5.6) |
| `tests/Unit/Aster.Messaging.Persistence.EFCore.Tests` | net8;net10;net11 | dispatcher song song với fake store/publisher; IVT từ EFCore |
| `tests/Unit/Aster.Messaging.Persistence.PostgreSql.Tests` | ″ | SQL builder, classifier, options |
| `tests/Unit/Aster.Messaging.Persistence.MongoDb.Tests` | ″ | map document, options, guard |
| `tests/Unit/Aster.Messaging.Transport.Redis.Tests` | ″ | key naming, mapper, validation, trim math |
| `tests/Integration/PostgreSql/Aster.Messaging.Persistence.PostgreSql.IntegrationTests` | ″ | `Testcontainers.PostgreSql` 4.17.0, image `postgres:17.<x>-alpine` |
| `tests/Integration/MongoDb/Aster.Messaging.Persistence.MongoDb.IntegrationTests` | ″ | `Testcontainers.MongoDb` 4.17.0, `mongo:8.0.<x>`, replica set 1 node |
| `tests/Integration/Redis/Aster.Messaging.Transport.Redis.IntegrationTests` | ″ | `Testcontainers.Redis` 4.17.0, `redis:7.4.<x>-alpine`; tham chiếu ContractTests |
| `tests/Benchmarks/Aster.Benchmarks.Comparison.Foundatio` | net10.0 | lib; `Foundatio.Mediator` 1.3.3; được phép override `LangVersion`/`InterceptorsNamespaces` cục bộ (spike S1) |
| `tests/Benchmarks/Aster.Benchmarks.Frameworks` | net10.0 | exe; `WolverineFx` 6.67.0 + ASTER generated |
| `tests/Benchmarks/Aster.Benchmarks.MappingModels` | net10.0 | lib; model mapping dùng chung, `[Mapper]` của Mapster và `MapsterGenerated/*.g.cs` (được commit) |
| `tests/Benchmarks/Aster.Benchmarks.ColdStart` | net10.0 | exe; harness process-per-measurement (§2.5) |
| `tests/Load/Aster.LoadHarness` | net10.0 | exe; Testcontainers RabbitMq/Kafka/MsSql/PostgreSql/MongoDb/Redis (§3) |

Ở mỗi `<x>`, phiên bản patch được chọn lúc thi công. Fixture ghi kèm digest trong comment (theo §R1.16).

### 0.3 `Directory.Packages.props` (Coordinator sở hữu)
```xml
<AsterNpgsqlEfVersion>10.0.4</AsterNpgsqlEfVersion>
<AsterNpgsqlEfVersion Condition="'$(TargetFramework)' == 'net8.0'">8.0.11</AsterNpgsqlEfVersion>
<AsterNpgsqlEfVersion Condition="'$(TargetFramework)' == 'net11.0'">11.0.0</AsterNpgsqlEfVersion>
<PackageVersion Include="Npgsql.EntityFrameworkCore.PostgreSQL" Version="$(AsterNpgsqlEfVersion)" />
<PackageVersion Include="MongoDB.Driver" Version="3.14.1" />
<PackageVersion Include="StackExchange.Redis" Version="3.4.35" />
<PackageVersion Include="Testcontainers.PostgreSql" Version="4.17.0" />
<PackageVersion Include="Testcontainers.MongoDb" Version="4.17.0" />
<PackageVersion Include="Testcontainers.Redis" Version="4.17.0" />
<PackageVersion Include="MassTransit" Version="8.5.12" />          <!-- Bench only; v9+ commercial: FORBIDDEN -->
<PackageVersion Include="Foundatio.Mediator" Version="1.3.3" />    <!-- Bench only -->
<PackageVersion Include="WolverineFx" Version="6.67.0" />          <!-- Frameworks/ColdStart only -->
<PackageVersion Include="Mapster" Version="10.0.14" />             <!-- Bench only -->
```
- `.config/dotnet-tools.json` thêm `mapster.tool` 10.0.14, chỉ dùng cho `eng/scripts/mapster-regen.ps1`.
- NuGetAudit giữ nguyên quy tắc A13: chỉ suppress cục bộ trong csproj benchmark. Nếu advisory chạm package runtime (Npgsql, MongoDB.Driver, SE.Redis) thì đó là **điểm dừng cứng**.
- `Microsoft.EntityFrameworkCore.Design` vẫn dùng `$(AsterEfCoreVersion)`. `eng/Aster.Messaging.Migrations.Design` thêm tham chiếu tới PostgreSql package và factory thứ hai.

### 0.4 Architecture tests (cập nhật allow-list và thêm luật mới)
```text
Aster.Messaging.Persistence.PostgreSql  P: Persistence.Abstractions, Persistence.EFCore (+closure)
                                        N: Npgsql.EntityFrameworkCore.PostgreSQL, PublicApiAnalyzers   transitive: "Npgsql"
Aster.Messaging.Persistence             P: Aster.Messaging, Persistence.Abstractions   N: M.E.Hosting/Logging.Abstractions, M.E.Options, PublicApiAnalyzers
Aster.Messaging.Persistence.EFCore      P: (hiện có) + Aster.Messaging.Persistence
Aster.Messaging.Persistence.MongoDb     P: Aster.Messaging, Persistence.Abstractions, Aster.Messaging.Persistence (CẤM EFCore, Microsoft.EntityFrameworkCore*)
                                        N: MongoDB.Driver, M.E.Logging.Abstractions, M.E.Hosting.Abstractions, M.E.Options, PublicApiAnalyzers
                                        transitive: "MongoDB.", "DnsClient", "SharpCompress", "Snappier", "ZstdSharp" (W0 chốt theo restore thực)
Aster.Messaging.Transport.Redis         P: Messaging.Abstractions, Transport.Abstractions
                                        N: StackExchange.Redis, M.E.Logging.Abstractions, PublicApiAnalyzers
                                        transitive: "StackExchange.Redis", "Pipelines.Sockets.Unofficial" (W0 chốt)
```
Luật mới:
1. `Npgsql*`, `MongoDB.*` và `StackExchange.Redis*` chỉ được xuất hiện trong đúng package adapter tương ứng (nằm dưới `src/**`), cùng với test và harness của package đó.
2. Public surface:
   - PostgreSql không lộ `Npgsql*`.
   - Redis không lộ `StackExchange.Redis*`.
   - MongoDb chỉ được lộ `MongoDB.Driver.IClientSessionHandle`.
3. Package benchmark (`MediatR`, `AutoMapper`, `Mediator.*`, `Riok.Mapperly`, `Mapster*`, `MassTransit*`, `Foundatio.Mediator*`, `WolverineFx*`) chỉ được nằm dưới `tests/Benchmarks/**`. Riêng `WolverineFx*` chỉ được nằm trong `Frameworks` và `ColdStart`.
4. `MassTransit_RestoredMajorIs8`: quét `project.assets.json`; major version khác `8` thì fail.
5. `Mediator_ComparisonHasNoIterationSetup`: dùng reflection trên mọi type trong các assembly benchmark mediator; nếu thấy method nào có `[IterationSetup]`/`[IterationCleanup]` thì fail.
6. `MongoDb_NoGlobalBsonRegistration`: quét source của package; nếu có `BsonSerializer.Register`, `BsonClassMap.Register` hoặc `ConventionRegistry.Register` thì fail.
7. `MapsterGenerated_HeaderMatchesCpm`: phiên bản tool ghi trong header của `MapsterGenerated/*.g.cs` phải bằng phiên bản `Mapster` trong CPM.
8. `Testcontainers.*` chỉ được nằm trong `tests/Integration/**`, `tests/Load/**` và `tests/Shared/**`.

### 0.5 API, version, CHANGELOG
- Version dùng trong các wave là `1.0.0-rc.1`. W5 đổi thành `1.0.0-rc.2` và chuyển toàn bộ `Unshipped` sang `Shipped` (giống cách làm ở Pha 9).
- Các mục CHANGELOG ("Changed"):
  - deny-list `ClientProperties` của Kafka thêm 5 khoá (§1.7);
  - thêm overload dialect trong EFCore;
  - store saga PostgreSQL dùng version do ứng dụng sinh;
  - đánh dấu số Mediator trong `report-p6.md` là superseded.

## 1. Hợp đồng additive vào package hiện có

### 1.1 `Aster.Messaging.Transport.Abstractions` (namespace `Aster.Messaging.Transport`)
```csharp
public readonly record struct TransportBatchItem(MessageEnvelope Envelope, string? Destination); // Destination null ⇒ Publish; khác null ⇒ Send(endpoint)
public sealed class TransportBatchResult
{   public TransportBatchResult(TransportPublishResult result);   // null ⇒ ArgumentNullException
    public TransportBatchResult(Exception error);                 // null ⇒ ArgumentNullException
    public TransportPublishResult? Result { get; }                // đúng một trong hai khác null
    public Exception? Error { get; } }
public static class TransportBatch { public const int MaxItems = 1000; }
public interface ITransportBatchPublisher        // implement trên IMessageTransport.Publisher
{   /// Phát mọi item theo thứ tự index rồi chờ confirm cả nhóm. results[i] tương đương kết quả/exception của Publish/Send đơn cho item i.
    Task<IReadOnlyList<TransportBatchResult>> PublishBatch(IReadOnlyList<TransportBatchItem> items, CancellationToken cancellationToken = default); }
```
`PublishBatch` **chỉ** ném exception trong các trường hợp sau:
- `ArgumentNullException`: `items` null.
- `ArgumentOutOfRangeException`: `Count` là 0 hoặc lớn hơn `MaxItems`.
- `TransportUnavailableException`: transport chưa được nối, và **chưa có item nào được phát**.
- `OperationCanceledException`: token của caller bị huỷ. Khi đó trạng thái của từng item là *không xác định*.

Mọi lỗi khác được trả về theo từng item.

### 1.2 `Aster.Messaging.Abstractions` (namespace `Aster.Messaging`)
```csharp
public interface IBatchPublishEndpoint
{   Task PublishBatch<TMessage>(IReadOnlyList<TMessage> messages, Func<TMessage, PublishOptions?>? options = null,
        CancellationToken cancellationToken = default) where TMessage : notnull; }
public sealed record BatchPublishFailure(int Index, string MessageId, string Reason, string? ExceptionType);
   // Reason ∈ { "not-confirmed", "unroutable", "transport-unavailable", "timeout", "rejected", "faulted" }
public sealed class BatchPublishException : MessagingException
{   public BatchPublishException(string message, IReadOnlyList<BatchPublishFailure> failures, int succeededCount);
    public IReadOnlyList<BatchPublishFailure> Failures { get; }   // sắp theo Index tăng dần
    public int SucceededCount { get; } }
```

### 1.3 `Aster.Messaging` (runtime)
```csharp
namespace Aster.Messaging;
public interface ITransportEnvelopeBatchPublisher   // MessagingRuntime implement; resolve qua `ITransportEnvelopePublisher is ITransportEnvelopeBatchPublisher`
{   bool SupportsNativeBatch(string transportName);  // Publisher của transport implement ITransportBatchPublisher
    Task<IReadOnlyList<TransportBatchResult>> PublishBatch(string transportName, IReadOnlyList<TransportBatchItem> items,
        CancellationToken cancellationToken = default); }
```
- `AddAsterMessaging` đăng ký `IBatchPublishEndpoint` với **cùng implementation và cùng lifetime** như `IPublishEndpoint` gốc của bus.
- `PublishBatch` khi transport không hỗ trợ batch native: gọi đường đơn tuần tự cho từng item, bắt exception của từng item. Riêng OCE do token của caller thì ném lại.

### 1.4 `Aster.Messaging.Persistence.Abstractions` (namespace `Aster.Messaging.Persistence`)
```csharp
public readonly record struct OutboxLeaseRef(Guid DeliveryId, Guid LeaseToken);
public interface IOutboxBatchStore
{   /// Hiệu ứng cột giống hệt MarkPublished cho mọi delivery có lease còn hiệu lực và token khớp; ≤500 item/round-trip.
    /// Trả về DeliveryId KHÔNG được cập nhật (mất lease/stale). Không ném cho lease mất; Count 0 ⇒ trả rỗng; >5000 ⇒ ArgumentOutOfRangeException.
    Task<IReadOnlyList<Guid>> MarkPublishedBatch(IReadOnlyList<OutboxLeaseRef> deliveries, CancellationToken cancellationToken = default); }
public enum InboxDuplicateCheck { InsertFirst = 0, CheckFirst = 1 }
```
XML doc của **`IOutboxBatchStore`** ghi: "Implementations must be safe for concurrent calls (including the IOutboxStore methods of the same instance)." `IOutboxStore` giữ nguyên (R10-9).

### 1.5 `Aster.Messaging.Persistence.EFCore` (namespace `Aster.Messaging.Persistence.EntityFrameworkCore`)
```csharp
public enum AsterStoreDialect { SqlServer = 0, PostgreSql = 1 }
public static class AsterMessagingModelBuilderExtensions   // overload mới; overload cũ ≡ SqlServer
{   public static ModelBuilder ConfigureAsterOutboxEntities(this ModelBuilder modelBuilder, AsterStoreDialect dialect, string schema = "messaging", bool excludeFromMigrations = true);
    public static ModelBuilder ConfigureAsterInboxEntities(this ModelBuilder modelBuilder, AsterStoreDialect dialect, string schema = "messaging", bool excludeFromMigrations = true);
    public static ModelBuilder ConfigureAsterSagaEntities(this ModelBuilder modelBuilder, AsterStoreDialect dialect, string schema = "messaging", bool excludeFromMigrations = true); }
public sealed class OutboxDispatcherOptions { /* … */ public int MaxPublishConcurrency { get; set; } = 1; }   // 1..256; type dời sang Aster.Messaging.Persistence + forward (R10-7)
public sealed class AsterInboxOptions { /* … */ public InboxDuplicateCheck DuplicateCheck { get; set; } = InboxDuplicateCheck.InsertFirst; }
```
- Giá trị dialect không hợp lệ (ngoài enum): `ArgumentOutOfRangeException`.
- Model ghi annotation `"Aster:StoreDialect"` (`int`) lên `OutboxMessage`, `InboxMessage` và `SagaStateEntity`.
- `MaxPublishConcurrency` ngoài khoảng 1..256 thì báo lỗi trong `ValidateOptions` (gom vào `MessagingConfigurationException`).

| Logic | SqlServer (giữ nguyên) | PostgreSql |
|---|---|---|
| Guid / string(n) / string max | `uniqueidentifier` / `nvarchar(n)` / `nvarchar(max)` | `uuid` / `varchar(n)` / `text` |
| Status / int / DateTime | `tinyint` / `int` / `datetime2` | `smallint` / `integer` / `timestamptz` |
| Default now | `SYSUTCDATETIME()` | `now()` |
| Saga Version | `rowversion`, `IsRowVersion()` | `bytea`, `IsConcurrencyToken()`, store gán 16 byte mới mỗi lần Insert/Update |
| Filter index | `[Status] < 2`, `[CompletedAtUtc] IS NOT NULL` | `"Status" < 2`, `"CompletedAtUtc" IS NOT NULL` |

- `EfCoreSagaStore` đọc annotation dialect. Với `PostgreSql`, store đặt `Version = Guid.NewGuid().ToByteArray()` trước `SaveChanges`, đồng thời giữ `OriginalValue = expected` để EF kiểm tra concurrency.

### 1.6 `Aster.Messaging.Persistence.SqlServer`
Không thêm public API. `SqlServerOutboxStore` implement `IOutboxBatchStore`, và `AddAsterSqlServerOutboxStore` đăng ký thêm `IOutboxBatchStore`. Câu SQL:
```sql
UPDATE d SET Status = 2, PublishedAtUtc = SYSUTCDATETIME(), LeaseToken = NULL, LeaseUntilUtc = NULL, LastError = NULL
OUTPUT inserted.Id
FROM [{schema}].[OutboxDeliveries] d WITH (ROWLOCK)
JOIN (VALUES (@i0,@t0), …) v(Id, LeaseToken) ON d.Id = v.Id AND d.LeaseToken = v.LeaseToken
WHERE d.Status = 1;
```
- Số dòng `VALUES` được làm tròn lên bucket {8, 32, 128, 500} và đệm bằng `(Guid.Empty, Guid.Empty)` để hạn chế số plan bị cache.
- Câu lệnh chạy trong `ExecuteWithDeadlockRetry` (retry lỗi 1205).

### 1.7 `Aster.Messaging.Transport.Kafka`
```csharp
namespace Aster.Messaging.Transport.Kafka;
public enum KafkaCompression { None = 0, Gzip = 1, Snappy = 2, Lz4 = 3, Zstd = 4 }
public sealed class KafkaTransport
{   /* … */
    public TimeSpan? ProducerLinger { get; set; }          // null ⇒ không đặt (mặc định librdkafka); 0..1000 ms, số ms nguyên
    public int? ProducerBatchSizeBytes { get; set; }       // null ⇒ không đặt; 1024..MaxMessageBytes (kiểm chéo lúc Start)
    public KafkaCompression ProducerCompression { get; set; } = KafkaCompression.None; }
```
- Setter dùng chung guard với các property khác: đặt sau `Start` thì ném `InvalidOperationException`; giá trị ngoài khoảng thì ném `ArgumentOutOfRangeException`. Kiểm chéo với `MaxMessageBytes` lúc `Start`; vi phạm thì ném `MessagingConfigurationException`.
- `BuildProducerConfig` map lần lượt sang `LingerMs`, `BatchSize` và `CompressionType`. **Mặc định sinh ra đúng config hiện tại**, được khoá bằng test so sánh `ProducerConfig`.
- Thêm vào deny-list `ClientProperties`: `linger.ms`, `queue.buffering.max.ms`, `batch.size`, `compression.type`, `compression.codec`.
- Publisher implement `ITransportBatchPublisher` (§4.6).

### 1.8 `Aster.Messaging.Transport.RabbitMQ`
Không thêm public API. Publisher implement `ITransportBatchPublisher` (§4.7).

## 2. Benchmark (A1–A4, ADR-024)

### 2.1 Sửa đo Mediator
- Xoá `MediatorComparisonBenchmarks` và thay bằng hai lớp, mỗi lớp có các method `Send_NoBehavior_<Lib>`, `Send_TwoBehaviors_<Lib>`, `Publish_TwoHandlers_<Lib>`. Mỗi lớp có `[MemoryDiagnoser]`, baseline là `AsterGenerated`.
  - `MediatorResolveOnceBenchmarks`: provider, scope và sender được tạo trong `[GlobalSetup]`.
  - `MediatorScopePerRequestBenchmarks`: mỗi invocation tạo `await using var s = provider.CreateAsyncScope()`, resolve, gọi rồi dispose.
- `<Lib>` gồm: `AsterRuntime`, `AsterGenerated`, `MediatR`, `Mediator` (martinothamar), `MassTransit`.
  - MassTransit dùng `services.AddMediator(cfg => cfg.AddConsumer<…>())`.
  - Request/response đi qua request client của mediator; consumer gọi `RespondAsync`.
  - Behavior được thay bằng 2 consume filter dạng pass-through.
  - Publish gửi tới 2 consumer.
- Foundatio nằm trong lib `Comparison.Foundatio`, ở các lớp `FoundatioResolveOnceBenchmarks` và `FoundatioScopePerRequestBenchmarks`. Mỗi lớp có `AsterGenerated` (fixture tên `*Processor`) làm baseline, cộng với `Foundatio`. Behavior dùng middleware của Foundatio, hoặc ghi `n/a` nếu Foundatio không có middleware.
- Wolverine nằm trong `Aster.Benchmarks.Frameworks`, lớp `FrameworkReferenceBenchmarks`, với hai kịch bản như trên. Gồm `AsterGenerated` (baseline) và `Wolverine`:
  - Gọi `IMessageBus.InvokeAsync<T>`.
  - Cấu hình `opts.Discovery.DisableConventionalDiscovery()` và chỉ `IncludeType` các handler fixture.
  - Codegen ở chế độ `Dynamic` (mặc định).
  - Host được start trong `[GlobalSetup]`.
- **Fairness gate ở `[GlobalSetup]`** (throw nếu vi phạm):
  - kết quả trả về đều bằng `43`;
  - counter behavior bằng `0`/`2` tuỳ kịch bản;
  - đủ 2 handler notification;
  - descriptor là Transient, trừ những trường hợp đã ghi trong bảng khác biệt;
  - fixture không có `IDisposable`.
- Lệnh `--verify-parity` của Program gọi `MediatorParity.VerifyAll()` (file thuộc lane mediator) và `MappingParity.VerifyAll()` (file thuộc lane mapping).

### 2.2 Bảng khác biệt ngữ nghĩa bắt buộc trong báo cáo
Bảng gồm các cột: `ExecutionContext` (Task/ValueTask), scope nội bộ (MassTransit và Wolverine tự tạo scope), validate lúc khởi động, cơ chế đăng ký (reflection, SG, interceptor, codegen runtime), và mô hình behavior.

### 2.3 Phạm vi mapping (lane mapping)
Kịch bản cũ (Flat10, Nested3+List10) được thêm `Mapster` và `MapsterGenerated`. Các kịch bản mới:

| Lớp | Kịch bản | ASTER rt/gen | AutoMapper | Mapperly | Mapster rt | Mapster.Tool | Viết tay |
|---|---|---|---|---|---|---|---|
| `MappingCollection1000Benchmarks` | `List<Src>`(1000) → `List<Dto>` | ✓ | ✓ | ✓ | ✓ | ✓ | baseline |
| `MappingWide50Benchmarks` | 50 property (int, long, string, decimal, DateTime, Guid, bool, double) | ✓ | ✓ | ✓ | ✓ | ✓ | baseline |
| `MappingRecordCtorBenchmarks` | class → positional record (ctor) | ✓* | ✓ | ✓ | ✓ | ✓* | baseline |
| `MappingIntoExistingBenchmarks` | map vào đích đã có (Flat10) | ✓* | ✓ | ✓ | ✓ | ✓* | baseline |
| `MappingNullableEnumBenchmarks` | `int?→int?`, `long?→long?`, enum→string, string→enum, enumA→enumB theo tên (giá trị số khác nhau), `enumA?→enumB?` | ✓* | ✓* | ✓ | ✓* | ✓* | baseline |

- `*` nghĩa là lane phải xác minh ở W1. Nếu không làm được bằng API/cấu hình có sẵn thì ghi `n/a` kèm lý do vào bảng của báo cáo và không tạo method benchmark cho ô đó. Converter tuỳ chỉnh chỉ được dùng khi đó là cách dùng chính thức của thư viện, và phải có footnote.
- Fixture tránh mọi cặp tên có thể bị flatten. Nếu thư viện có công tắc thì phải tắt. Riêng Mapster: dùng instance `TypeAdapterConfig` riêng, gọi `.Compile()` ở setup, **không** dùng `GlobalSettings`.
- Mọi lớp phải kiểm tra parity JSON so với bản viết tay ở `[GlobalSetup]`.

### 2.4 Mapster.Tool (sinh rồi commit)
- Interface `[Mapper]` và `IRegister` nằm trong `Aster.Benchmarks.MappingModels`. Lệnh `eng/scripts/mapster-regen.ps1` làm các bước: build lib → `dotnet tool run dotnet-mapster mapper -a <dll> -o MapsterGenerated -n Aster.Benchmarks.MappingModels.MapsterGenerated` → chèn header `// <auto-generated> Mapster.Tool 10.0.14; command: …; generated: <date>; DO NOT EDIT`.
- File sinh ra được commit. Comparison và ColdStart compile file này qua ProjectReference tới lib.

### 2.5 Cold start (`Aster.Benchmarks.ColdStart`)
- Lệnh `dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.ColdStart -- --runs 20 [--case <id>]`.
- Process cha publish bản Release vào `artifacts/coldstart/bin` một lần. Sau đó, với mỗi case, chạy `dotnet <dll> --child <id>` **tuần tự** N lần, đặt `DOTNET_TieredPGO` theo mặc định và **không** dùng ReadyToRun.
- Process con đo từ dòng đầu của `Main` tới khi có kết quả đầu tiên (`tFirstResultMs`). Nó cũng đo `tSinceProcessStartMs = now − Process.StartTime`. Kết quả in ra một dòng JSON `{case,tFirstResultMs,tSinceProcessStartMs,allocBytes}`.
- Các case:
  - mediator: `mediator.aster-runtime`, `mediator.aster-generated`, `mediator.mediatr`, `mediator.martinothamar`, `mediator.masstransit`, `mediator.foundatio`, `mediator.wolverine` (gồm cả host start; bảng framework);
  - mapping: `mapping.aster-runtime`, `mapping.aster-generated`, `mapping.automapper`, `mapping.mapperly`, `mapping.mapster`, `mapping.mapster-tool`, `mapping.handwritten`.
  - Workload là Flat10 cho mapping và `Send` 0 behavior cho mediator.
- Báo cáo các chỉ số median, p90 và min cho mỗi case. Process con lỗi thì case đó bị đánh dấu `FAILED`.
- Lớp `ColdStartCases` có hai file: `ColdStartMediatorCases.cs` (lane mediator) và `ColdStartMappingCases.cs` (lane mapping). Case được đăng ký qua attribute `[ColdStartCase("id")]`, nên không có file registry dùng chung.

### 2.6 Báo cáo
- `docs/benchmarks/report-p10.md` theo định dạng §6.7 của Pha 6–9, cộng thêm các mục: "Cold start", "Framework reference (Wolverine)", "Mapping coverage matrix (n/a + lý do)" và "Superseded" (liệt kê phần nào của `report-p6.md` bị thay thế và vì sao).
- Thêm ghi chú đầu file `report-p6.md` (chỉ thêm, không sửa số liệu): "Mediator section superseded — InvocationCount=1 artefact (ADR-024)".

## 3. Load harness (A5, ADR-025)

### 3.1 CLI
```
dotnet run -c Release --project tests/Load/Aster.LoadHarness -- --scenario <id> [--messages 100000] [--warmup 5000]
  [--payload-bytes 512] [--producers 16] [--consumer-concurrency 16] [--prefetch 64] [--repeat 3] [--max-duration 600s]
  [--publish-mode single|batch] [--batch-size 100] [--outbox-concurrency 1] [--outbox-batch 50]
  [--kafka-linger-ms <n>] [--kafka-batch-bytes <n>] [--kafka-compression none|lz4|zstd|gzip|snappy]
  [--inbox-duplicates 0.0] [--inbox-check insert-first|check-first] [--out artifacts/load/<sha>]
```
Tham số không hợp lệ thì exit code 2. Một option chưa được implement ở commit hiện tại (ví dụ `batch` trước khi W2 merge) thì exit code 3 kèm thông báo; harness **không được** tự chuyển sang mode khác.

### 3.2 Kịch bản (id cố định; file nằm tại `Scenarios/<Area>/`, được khám phá qua `[LoadScenario("id")]`)
| Id | Mô tả | Owner |
|---|---|---|
| `rabbitmq.publish` | P producer, mỗi producer `await Publish` (hoặc `PublishBatch`) | w2-load |
| `rabbitmq.e2e` | publish → consume (prefetch, concurrency), đo độ trễ | w2-load |
| `kafka.publish` / `kafka.e2e` | 6 partition, `PartitionKey = i % 64` | w2-load |
| `outbox.sqlserver.enqueue` | T writer, mỗi transaction gồm 1 hàng domain và 1 lần enqueue | w2-load |
| `outbox.sqlserver.rabbitmq` / `.kafka` | seed N hàng (mỗi transaction 1000 hàng), dispatcher drain, consumer đếm | w2-load |
| `inbox.sqlserver` | consume với tỉ lệ trùng cho trước, so `insert-first` với `check-first` | w2-load |
| `outbox.postgresql.enqueue` / `.rabbitmq` | như SQL Server | w3-postgres |
| `redis.publish` / `redis.e2e` | như RabbitMQ | w3-redis |
| `outbox.mongodb.enqueue` / `.rabbitmq` | như SQL Server | w4-mongodb |

### 3.3 Đo lường và hợp lệ
- Các chỉ số đo, cách xác minh tính đúng và cách lặp 3 lần được quy định ở ADR-025.
- Container broker/DB bị giới hạn 2 CPU / 2 GiB (`NanoCPUs`, `Memory`). Riêng SQL Server có `MSSQL_MEMORY_LIMIT_MB=2048`.
- Kết quả là JSON (một object mỗi run) cộng với `summary.md`.
- Báo cáo được commit tại `docs/benchmarks/load-before-<sha>.md` (W2) và `load-after-<sha>.md` (W4). Báo cáo phải có:
  - phần Environment: CPU, RAM, OS, phiên bản Docker Desktop, kernel WSL2, image cùng digest, giới hạn container;
  - bảng kết quả;
  - mục Limits đúng như ADR-025 §6;
  - lệnh tái lập.

## 4. Throughput (B, ADR-026)

### 4.1 Bất biến chung
- **I1 – At-least-once.** Một delivery đã được confirm nhưng chưa được mark thì sẽ được publish lại. Mất lease, mark lỗi hoặc crash đều chỉ có thể sinh **trùng lặp**, không bao giờ làm mất message.
- **I2 – Tương đương từng item.** Kết quả của item i trong `PublishBatch` cùng lớp với kết quả của đường đơn (cùng kiểu exception, cùng `Confirmed`/`Routed`). Hệ quả: phân loại lỗi trong dispatcher là **một bảng duy nhất**, dùng chung cho cả hai đường.
- **I3 – Mặc định không đổi.** Với `MaxPublishConcurrency = 1`, đường mã hiện tại được giữ nguyên (đã có test hồi quy ở các file đóng băng). Kafka với option mặc định sinh `ProducerConfig` giống hệt bản cũ, và RabbitMQ dùng đường đơn như cũ.
- **I4 – DLQ.** Ngữ nghĩa DLQ của transport (§R2 N1/N2) và DLQ của outbox (`MaxAttempts`, `max-attempts-exceeded`, `invalid-envelope`) không đổi. Batch không bao giờ được dùng để produce hay publish bản DLQ, redelivery hay admin.

### 4.2 Bảng phân loại kết quả item trong dispatcher (dùng chung cho đơn và batch)
| Kết quả | Hành động | Outcome metric |
|---|---|---|
| `Confirmed && Routed` | gọi hook `BeforeMarkPublished`, rồi đưa vào bộ đệm mark | `published`, `lease_lost`, `completion_failed`, hoặc `mark_outcome_unknown` |
| `!Routed` | `HandleMessageFailure("TransportPublishResult:Unroutable")` | `rescheduled` hoặc `dead_lettered` |
| `!Confirmed` | `HandleMessageFailure("TransportPublishResult:NotConfirmed")` | ″ |
| `ArgumentException`, `MessageRejectedException` | `MarkDeadLettered(FormatSafeError)` | `dead_lettered` |
| `TransportUnavailableException`/`IsTransportUnavailable`, hoặc hết `PublishTimeout` | bật cờ circuit; **dừng khởi chạy việc mới**; release item đó (không tính attempt) | `released` |
| OCE do stop token | dừng; release | `released` |
| Exception khác | `HandleMessageFailure(FormatSafeError)` | `rescheduled` hoặc `dead_lettered` |

### 4.3 Thuật toán `RunOnceAsync` khi `MaxPublishConcurrency = C > 1`
1. Claim batch như hiện tại.
2. Duyệt tuần tự theo thứ tự claim:
   - transport lạ (foreign) → release;
   - `AttemptCount > MaxAttempts` → dead-letter;
   - destination hoặc envelope không hợp lệ → dead-letter.

   Phần còn lại gọi là *publishable*.
3. Nhóm các item publishable theo `TransportName`:
   - `SupportsNativeBatch(T)`: chia thành chunk ≤ `TransportBatch.MaxItems` (`1000`, refinement [ADR-041](../../adr/ADR-041-outbox-kafka-throughput.md)) theo thứ tự claim và đặt chỗ `min(chunk.Count, C)` permit từ semaphore. Các chunk của **cùng** transport chạy **nối tiếp nhau**; các transport khác nhau chạy song song.
   - Ngược lại: chia thành *key lane*, với khoá là `(T, PartitionKey)` nếu `PartitionKey` khác null, còn không thì là `(T, DeliveryId)`. Item trong cùng lane chạy tuần tự; tối đa C lane chạy đồng thời. Nếu một item lỗi, phần chưa bắt đầu của lane đó bị release (R10-1).
   - `C > 1` mà store không có `IOutboxBatchStore` ⇒ Warning 3063 và chạy với `C = 1` (R10-9).
4. **Lease budget:** chỉ được bắt đầu một chunk/item khi `elapsed + PublishTimeout < LeaseDuration − safetyMargin`, với `safetyMargin = max(1 s, 10% × LeaseDuration)` và `elapsed` tính từ **trước** `Claim` (R10-8). Chunk dùng một deadline `PublishTimeout` chung cho tối đa `min(BatchSize, 1000)` item (khuyến nghị cấu hình `(BatchSize × payload / băng thông) < PublishTimeout`, xem ADR-041).
5. `C` (`MaxPublishConcurrency`) là số permit đồng thời trên semaphore (và số key-lane tối đa cho transport không native-batch), không phải giới hạn số item đang bay trong một chunk native-batch; khi một item lỗi reschedule giữa chunk, các item cùng key phía sau **trong cùng chunk** vẫn có thể publish (phạm vi ảnh hưởng tăng từ `≤ C − 1` lên `≤ chunk`; chỉ chuỗi thành công liên tiếp được bảo đảm thứ tự, xem §R1 R10-1 và ADR-041). Mỗi item có một span `outbox dispatch` riêng như hiện tại.
6. **Mark:**
   - Nếu store implement `IOutboxBatchStore`: flush khi bộ đệm ≥ 100, khi không còn item đang bay, và luôn flush trước bước release cuối.
   - Delivery trả về là "lost" thì ghi Warning 3062 (chỉ log số lượng) và outcome `lease_lost` cho đúng các delivery đó (hoặc Info 3067 / `mark_outcome_unknown` nếu retry sau lần thử lỗi trước có thể đã commit, bao gồm gọi batch > 500 phần tử chia chunk).
   - Flush ném exception (hoặc hết retry) thì ghi Warning 3061 (chỉ log type) và outcome `completion_failed` cho cả bộ đệm, **không reschedule**.
   - Nếu store không có `IOutboxBatchStore`: gọi `MarkPublished` cho từng item ngay khi item xong.
7. **Kết thúc / stop:**
   - Dừng khởi chạy việc mới.
   - Chờ item đang bay xong (chúng nhận linked token).
   - Flush mark.
   - Release mọi item chưa bắt đầu hoặc bị huỷ (dùng `CompletionTimeout` riêng).
   - `processed` = số item đã có outcome khác `released`.
8. Khi khởi động với `C > 1`, ghi Info 3060: "publish concurrency {C}; claim order is preserved only per (transport, PartitionKey) and only for consecutive successes; a failure releases the rest of that key".

**Thứ tự:** xem ADR-026 §3. Nhắc lại: có `PartitionKey` thì thứ tự claim được giữ trong `(transport, key)` trong phạm vi một batch. Ngoài phạm vi đó thì không có bảo đảm nào.

### 4.4 Runtime `IBatchPublishEndpoint.PublishBatch`
1. Validate `messages` (null ⇒ `ArgumentNullException`; Count 0 hoặc lớn hơn 1000 ⇒ `ArgumentOutOfRangeException`). Gọi `options(message)` đúng một lần cho mỗi message, theo thứ tự.
2. Mỗi message đi qua đúng các bước của `Publish` đơn: chọn transport, contract, serialize, validate header/size, `MessageId` (null ⇒ sinh mới; trùng trong batch ⇒ `ArgumentException`). **Mọi message đều phải validate xong trước khi phát message nào**. Lỗi validate thì ném ngay và không gửi gì.
3. Mọi message phải đi về cùng một transport, nếu không thì ném `ArgumentException("All messages in a batch must target the same transport.")`.
4. Gọi `ITransportEnvelopeBatchPublisher.PublishBatch`. Item nào không đạt (`!Confirmed`, `!Routed`, hoặc có lỗi) thì được thu vào `BatchPublishFailure`. Nếu có ít nhất một failure, ghi Warning 2190 (transport, số failure, tổng) rồi ném `BatchPublishException` **sau khi** mọi item đã có kết quả. Message của exception là cố định và không chứa payload.
5. Telemetry tương đương N lần `Publish` (N span `publish`, metric `sent.messages`), cộng thêm histogram `aster.messaging.publish.batch_size`.

### 4.5 Inbox `CheckFirst`
- Áp dụng cho cả EF (`AsterInboxOptions`) và Mongo (`AsterMongoInboxOptions`).
- Trước khi mở transaction: chạy `AnyAsync` với `AsNoTracking` trên PK `(ConsumerName, TransportName, MessageId)` (Mongo: `find` theo `_id`, có `limit 1`).
  - Có kết quả: coi là duplicate, đi đúng đường suppress hiện tại (log, không chạy consumer), và **không mở transaction**.
  - Không có kết quả: chạy đường `InsertFirst` hiện tại không đổi. Insert vẫn là nguồn quyết định duy nhất.
- Lỗi của truy vấn kiểm tra bị ném ra như exception transient thông thường (để runtime retry).

### 4.6 Kafka batch
- Validate mọi item trước. Mỗi destination `Send` phân biệt được kiểm tra topic **một lần** (dùng cache hiện có).
- Gọi `ProduceAsync` cho mọi item theo thứ tự index **mà không await từng cái** (producer idempotent, `MaxInFlight=5` giữ thứ tự trong partition), rồi `await Task.WhenAll`. Deadline chung là `PublishTimeout`, khớp với `message.timeout.ms` hiện có.
- Lỗi của từng item được map qua `KafkaErrorMapper.ToException`, giống hệt đường đơn. Wrapper recovery của producer theo dõi số lời gọi đang bay như hiện tại.

### 4.7 RabbitMQ batch
- Chọn một slot theo `SelectIdleFirstSlot` và giữ `slot.Gate` trong **suốt** quá trình phát và chờ confirm của cả batch. Hệ quả là channel đó không bị reset hay khai báo topology trong lúc batch đang chạy.
- Với mỗi item, theo thứ tự index:
  - khai báo exchange nếu cần (dùng logic hiện có);
  - gọi `BasicPublishAsync(...)` và lưu `ValueTask` thành `Task` mà **không await**;
  - `mandatory` giữ như đường đơn (Send = true).
- Sau đó `await` từng task theo thứ tự với deadline `PublishTimeout` chung.
- Map exception theo đường đơn: `PublishException` → `Confirmed=false`; return → `Routed=false`; channel đóng thì những item chưa có kết quả nhận `TransportUnavailableException`.
- Kết quả spike **S4** quyết định cách làm:
  - Nếu RabbitMQ.Client 7.3.0 **không** an toàn hoặc **không** giữ thứ tự khi có nhiều publish chồng nhau trên một channel đã bật tracking, thì batch chạy tuần tự từng item trên slot (vẫn đúng, chỉ không nhanh hơn). Ghi known limitation, và **cấm** lách bằng cách tự gom ack.
- Không đổi đường `Publish`/`Send` đơn. `PublisherConfirms=false` thì batch trả `Confirmed=false` cho mọi item (đúng như đường đơn).

## 5. `Aster.Messaging.Persistence.PostgreSql` (C, ADR-027)

### 5.1 Public API
```csharp
namespace Aster.Messaging.Persistence.PostgreSql;
public static class AsterPostgreSqlMessagingServiceCollectionExtensions
{   public static IServiceCollection AddAsterPostgreSqlOutboxStore(this IServiceCollection services, string connectionString, string schema = "messaging");
    public static IServiceCollection AddAsterPostgreSqlMessagingSchema(this IServiceCollection services, string connectionString, string schema = "messaging"); }
public sealed class AsterPostgreSqlMessagingSchemaDbContext : DbContext
{   public AsterPostgreSqlMessagingSchemaDbContext(DbContextOptions<AsterPostgreSqlMessagingSchemaDbContext> options); }
public static class AsterPostgreSqlMessagingSchemaMigrator
{   public static Task MigrateAsync(IServiceProvider services, CancellationToken cancellationToken = default); }
```
- `AddAsterPostgreSqlOutboxStore` đăng ký singleton `IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`. `TryAdd` cho `IDbUniqueViolationClassifier` (bản PostgreSQL), cùng hosted service `PostgreSqlStoreSchemaValidator`.
- Connection string của store bị **ép** `Include Error Detail=false` và `Enlist=false`. Chuỗi rỗng hoặc parse lỗi thì ném `ArgumentException`, và message không chứa chuỗi đó.
- Schema được kiểm bằng `PersistenceSchemaValidation.ValidateSchema`, giống SQL Server.
- Người dùng cấu hình `DbContext` của module bằng `UseNpgsql(...)` cộng `modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql)`, và tương tự cho Inbox và Saga.

### 5.2 Claim (một round-trip; tham số `@transports text[]`, `@batch int`, `@lease interval`)
```sql
WITH c AS (
  SELECT d."Id", d."NextAttemptAtUtc" AS "PrevNext" FROM "{s}"."OutboxDeliveries" d
  WHERE d."Status" < 2 AND d."NextAttemptAtUtc" <= now() AND d."TransportName" = ANY(@transports)
  ORDER BY d."NextAttemptAtUtc", d."CreatedAtUtc" LIMIT @batch FOR UPDATE SKIP LOCKED),
u AS (
  UPDATE "{s}"."OutboxDeliveries" d SET "Status" = 1, "LeaseToken" = gen_random_uuid(), "LeaseUntilUtc" = now() + @lease,
    "NextAttemptAtUtc" = now() + @lease, "AttemptCount" = d."AttemptCount" + 1
  FROM c WHERE d."Id" = c."Id"
  RETURNING d."Id", d."LeaseToken", d."AttemptCount", d."TransportName", d."Destination", d."RoutingKey",
            d."OutboxMessageId", d."CreatedAtUtc", c."PrevNext")
SELECT u.…, m.… FROM u LEFT JOIN "{s}"."OutboxMessages" m ON m."Id" = u."OutboxMessageId"
ORDER BY u."PrevNext", u."CreatedAtUtc", u."Id";
```
- Thứ tự trả về phải giống SQL Server: sắp theo `NextAttemptAtUtc` **trước khi** claim (`PrevNext`), rồi `CreatedAtUtc`, rồi `Id`.
- Envelope hỏng (message null hoặc thiếu cột) trả về sentinel invalid, giống SQL Server.
- Các câu `MarkPublished`, `Reschedule`, `MarkDeadLettered`, `ReleaseLease` có **cùng hiệu ứng cột** với SQL Server, và mỗi lời gọi dùng một connection lấy từ pool.
- `MarkPublishedBatch` (≤ 500 item mỗi round-trip): `UPDATE … FROM unnest(@ids::uuid[], @tokens::uuid[]) v(id, tok) WHERE d."Id" = v.id AND d."LeaseToken" = v.tok AND d."Status" = 1 RETURNING d."Id"`.
- Các thao tác `Claim`, `Replay`, `CancelScheduled`, `Delete*` và `MarkPublishedBatch` chạy trong `ExecuteWithConflictRetry` (retry lỗi `40P01`/`40001`, 3 lần, 50/100/200 ms ± 50%). Hết lượt retry thì ném `MessagingException("The operation was chosen as a deadlock victim repeatedly.")`, giữ đúng message của SQL Server để cleanup service nhận diện được.

### 5.3 Admin, cleanup, statistics
- Các thao tác này tương đương SQL Server (§2.6, §R1.10 và §R1.11 của Pha 6–9):
  - `GetDeadLettered`: 1..1000 bản, cũ nhất trước;
  - `Replay`: ≤ 1000 id, chỉ áp dụng cho bản DeadLettered;
  - `CancelScheduled`: chỉ khi mọi delivery còn Pending;
  - `Delete*`: `DELETE … WHERE "Id" IN (SELECT … LIMIT @n FOR UPDATE SKIP LOCKED)`. Outbox chỉ bị xoá khi mọi delivery đều Published; xoá bằng cascade.
- `GetStatistics` phải đọc qua index (kiểm bằng `EXPLAIN (FORMAT JSON)` sau khi seed 20k hàng và `ANALYZE`).

### 5.4 Unique, validator, migration
- `PostgreSqlUniqueViolationClassifier`: `DbUpdateException.InnerException is PostgresException { SqlState: "23505" } p && p.ConstraintName == constraintName`.
- `PostgreSqlStoreSchemaValidator` (hosted service, chạy khi start):
  1. Migration cuối của `AsterPostgreSqlMessagingSchemaDbContext` đã được áp dụng. Nếu chưa thì báo lỗi: "run AsterPostgreSqlMessagingSchemaMigrator".
  2. Kiểm tra mọi `DbContext` có `IOutboxPublisher<T>` dùng provider Npgsql và cùng DB target như ADR-027 §8, với timeout 10 giây và fail closed.
  3. Kiểm tra annotation dialect của model là `PostgreSql`. Sai thì báo lỗi: "configure entities with AsterStoreDialect.PostgreSql".
- Migration `InitialPostgreSqlMessagingSchema` gồm schema, 4 bảng, PK/FK/index giữ tên như SQL Server, và `__EFMigrationsHistory` trong schema. Migration được sinh bằng `dotnet ef migrations add` qua project design.

### 5.5 Logging (EventId 3500–3599)
| Id | Mức | Nội dung |
|---|---|---|
| 3501 | Error | Migration chưa được áp dụng |
| 3502 | Error | DB target không khớp |
| 3503 | Warning | Retry khi xung đột (mã `SqlState`, lần thứ mấy) |
| 3504 | Warning | `Include Error Detail` bị ép về `false` |

Không bao giờ log `PostgresException.Message`/`Detail`, connection string hay host.

### 5.6 Conformance kit (`tests/Shared/Aster.Messaging.Persistence.ConformanceTests`, viết MỚI)
- Các lớp abstract: `OutboxStoreConformanceTests`, `OutboxBatchStoreConformanceTests`, `OutboxAdminConformanceTests`, `CleanupStoreConformanceTests`, `SagaStoreConformanceTests`, `InboxConformanceTests`, `DispatcherConcurrencyConformanceTests`.
- Các hook abstract: `CreateStoreAsync`, `SeedAsync(OutboxSeed[])`, `ReadDeliveryAsync(id)`, `AdvanceDbClockAsync` (thực ra là chờ hoặc đặt `NextAttemptAtUtc` trực tiếp), `CreateConsumeHostAsync(...)` và `ReadInboxCountAsync`.
- Mỗi provider subclass trong một file **mới**: SQL Server `SqlServerConformanceTests.cs`, PostgreSQL `PostgreSqlConformanceTests.cs`, Mongo `MongoConformanceTests.cs`.
- Không sửa file nào có trong `eng/frozen-tests.sha256`.

## 6. `Aster.Messaging.Persistence.MongoDb` (D, ADR-028)

### 6.1 Public API
```csharp
namespace Aster.Messaging.Persistence.MongoDb;
public sealed class AsterMongoMessagingOptions
{   public string? DatabaseName { get; set; }                // bắt buộc; ^[A-Za-z0-9_-]{1,63}$
    public string CollectionPrefix { get; set; } = "aster_";  // ^[a-z0-9_]{1,32}$
    public string? DefaultTransport { get; set; }
    public TimeSpan? PublishedOutboxRetention { get; set; }   // null ⇒ không TTL (mặc định không xoá); ≥ 1h
    public TimeSpan? ProcessedInboxRetention { get; set; }    // null ⇒ không TTL; ≥ 1h
    public TimeSpan? CompletedSagaRetention { get; set; }     // null ⇒ giữ
    public TimeSpan ReplayHorizon { get; set; } = TimeSpan.FromDays(3);
    public bool CreateIndexes { get; set; } = true; }        // false ⇒ chỉ validate index tồn tại, thiếu ⇒ lỗi start
public sealed class MongoOutboxPublishOptions : MessageOptions
{   public IList<string> Transports { get; } = new List<string>();
    public string? SendTo { get; set; }
    public DateTimeOffset? NotBefore { get; set; } }          // ngữ nghĩa như OutboxPublishOptions (≤ 365 ngày)
public interface IMongoOutboxPublisher
{   Task EnqueueAsync<TMessage>(IClientSessionHandle session, TMessage message, MongoOutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default) where TMessage : notnull; }
public interface IMongoConsumeSession { IClientSessionHandle Session { get; } }   // ngoài consumer inbox ⇒ InvalidOperationException
public sealed class AsterMongoInboxOptions
{   public ISet<Type> Consumers { get; } = new HashSet<Type>();
    public InboxDuplicateCheck DuplicateCheck { get; set; } = InboxDuplicateCheck.InsertFirst; }
public sealed class AsterMongoSagaStoreOptions { public ISet<Type> Sagas { get; } = new HashSet<Type>(); }
namespace Microsoft.Extensions.DependencyInjection;
public static class AsterMongoMessagingServiceCollectionExtensions
{   public static IServiceCollection AddAsterMongoMessaging(this IServiceCollection services, Action<AsterMongoMessagingOptions> configure);
    public static IServiceCollection AddAsterMongoInbox(this IServiceCollection services, Action<AsterMongoInboxOptions> configure);
    public static IServiceCollection AddAsterMongoSagaStore(this IServiceCollection services, Action<AsterMongoSagaStoreOptions> configure); }
```
- `AddAsterMongoMessaging` đăng ký `IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMongoOutboxPublisher` (scoped) và hosted service `MongoMessagingStartupValidator`. Validator kiểm tra lần lượt: có `IMongoClient` trong DI, topology là replica set hoặc mongos, tạo hoặc validate index, chạy `collMod` cho TTL, và cảnh báo 3201.
- Dispatcher được bật bằng `AddAsterOutboxDispatcher(...)` từ package `Aster.Messaging.Persistence` (R10-7), nên Mongo không kéo theo EF Core.
- `AddAsterMongoInbox` và `AddAsterMongoSagaStore` mà không có `AddAsterMongoMessaging` thì báo lỗi lúc start.
- `EnqueueAsync`:
  - `session` null ⇒ `ArgumentNullException`;
  - `!session.IsInTransaction` ⇒ `InvalidOperationException("…requires an active MongoDB transaction…")`;
  - `session.Client` khác client đã đăng ký ⇒ `ArgumentException`;
  - các validate còn lại (contract, transport, `SendTo`, `NotBefore`, header) giống `IOutboxPublisher<T>`.

  Mỗi transport sinh một document delivery. Với `NotBefore ≤ now`, `nextAttemptAtUtc` được đặt bằng `$$NOW` (qua update pipeline hoặc `$expr`, R10-12). Không dùng `hello.localTime`.

### 6.2 Collection và index (`{p}` = `CollectionPrefix`)
| Collection | Document | Index |
|---|---|---|
| `{p}outbox` | `_id` Guid, `outboxMessageId`, `status` int, `transportName`, `destination`, `routingKey`, `attemptCount`, `nextAttemptAtUtc`, `leaseToken`, `leaseUntilUtc`, `createdAtUtc`, `publishedAtUtc`, `deadLetteredAtUtc`, `lastError` (≤ 4000), `env` {id, type, ver, ct, created, corr, cause, tp, tenant, pk, h (document), body BinData} | `ix_claim_v2` {nextAttemptAtUtc:1,createdAtUtc:1,transportName:1,_id:1} partial `status<2`; `ix_msg` {outboxMessageId}; `ix_env_id` {env.id}; `ix_dlq` {status,deadLetteredAtUtc}; TTL `ix_ttl_published` {publishedAtUtc} partial `status=2` (khi có retention) |
| `{p}inbox` | `_id` {c,t,m}, `type`, `processedAtUtc` | TTL `ix_ttl_processed` (khi có retention) |
| `{p}sagas` | `_id` {s,c}, `state`, `data` string, `tenantId`, `version` long, `createdAtUtc`, `updatedAtUtc`, `completedAtUtc` | TTL `ix_ttl_completed` (khi có retention) |

### 6.3 Claim, mark, admin
- Claim và claim token dùng chung cho cả batch theo ADR-028 §5. `ClaimedOutboxDelivery.LeaseToken` vì vậy có cùng giá trị cho mọi delivery trong một batch (hợp lệ theo hợp đồng "per-claim").
- `MarkPublished`: `updateOne({_id, leaseToken, status: 1}, [{$set: {status: 2, publishedAtUtc: "$$NOW", leaseToken: null, leaseUntilUtc: null, lastError: null}}])`. Kết quả là `true` khi `matched == 1`.
- `MarkPublishedBatch`:
  - nhóm item theo `LeaseToken`;
  - mỗi nhóm chạy `updateMany({_id ∈ ids, leaseToken, status: 1}, …)`;
  - xác định delivery mất lease bằng `find({_id ∈ ids, leaseToken ≠ token}, {_id})` (đây là công thức duy nhất, R10-12), và chỉ chạy bước này khi `modified < count`.
- `Reschedule`, `MarkDeadLettered`, `ReleaseLease`, `Replay` (chỉ DeadLettered), `CancelScheduled` (dùng transaction nội bộ, chỉ xoá khi mọi delivery của `outboxMessageId` còn Pending), `GetStatistics` và `GetDeadLettered` có ngữ nghĩa giống EF.
- `lastError` qua `TruncateError`.

### 6.4 Inbox middleware (`IConsumeMiddleware`)
- Consumer không thuộc `Consumers` thì gọi `next()` ngay.
- Ngược lại:
  1. Nếu `CheckFirst` thì chạy §4.5.
  2. `StartSession` → `StartTransaction(snapshot, majority, primary)` → `InsertOne(inbox)`. Gặp lỗi 11000 thì `Abort`, log duplicate (3610), rồi return.
  3. Đưa session vào `IMongoConsumeSession` của scope.
  4. `next()`.
  5. `CommitTransaction` bằng `CancellationToken.None`, retry tối đa 3 lần khi gặp nhãn `UnknownTransactionCommitResult`.
- Exception (gồm cả `TransientTransactionError`) dẫn tới `Abort` best-effort, rồi ném lại.
- Sau mỗi attempt thì dispose session.

### 6.5 Saga store (`ISagaStore`, scoped)
- `CanStore(t)` ⇔ `t ∈ Sagas`.
- Nếu scope có session inbox đang hoạt động thì dùng session đó.
- `Load` trả `ConcurrencyToken = version` (`long`).
- `Insert` đặt `version = 1`. Gặp lỗi 11000 thì ném `SagaConcurrencyException`.
- `Update` chạy `updateOne({_id, version: expected}, {$set…, $inc: {version: 1}})`. `matched == 0` thì ném `SagaConcurrencyException`.
- Data lớn hơn 1 MiB thì ném `SagaDataTooLargeException`. `TenantId` theo §R1.7.

### 6.6 Logging (EventId 3600–3699)
| Id | Mức | Nội dung |
|---|---|---|
| 3601 | Error | Topology không hỗ trợ transaction |
| 3602 | Warning | TTL được đổi bằng `collMod` |
| 3603 | Error | Thiếu hoặc lệch index (`CreateIndexes=false`) |
| 3606 | Error | `ix_claim_v2` đã tồn tại nhưng lệch key/partial filter (`CreateIndexes=true`) |
| 3608 | Warning | `ix_claim` cũ còn tồn tại song song với `ix_claim_v2` (không tự drop, gợi ý drop sau khi xác nhận nâng cấp) |
| 3610 | Debug | Inbox duplicate |
| 3611 | Warning | Commit không rõ kết quả, đang retry |

Không bao giờ log connection string, credential hay `MongoException.Message`; chỉ log `Code`/`CodeName`/label.

## 7. `Aster.Messaging.Transport.Redis` (E, ADR-029)

### 7.1 Public API (namespace `Aster.Messaging.Transport.Redis`)
```csharp
public enum RedisStartupConnectMode { Block = 0, Background = 1 }
public sealed class RedisSecurityOptions
{   public string? User { get; set; }
    public Func<string?>? PasswordProvider { get; set; }
    public bool UseTls { get; set; }
    public string? TlsHost { get; set; }
    public string? CaCertificatePath { get; set; }
    public string? ClientCertificatePath { get; set; }
    public Func<string?>? ClientCertificatePasswordProvider { get; set; }
    public bool AllowPlaintextCredentials { get; set; } }
public sealed class RedisTransport : IMessageTransport, ITransportHealthProbe, IDeadLetterQueueAdmin
{   public RedisTransport(ILogger<RedisTransport>? logger = null);
    public RedisTransport EndPoints(string endpoints);                 // "host:port[,host:port]"; bắt buộc; cấm '@', "password=", "user="
    public RedisTransport ConfigureSecurity(Action<RedisSecurityOptions> configure);
    public string KeyPrefix { get; set; } = "aster";                   // ^[a-z0-9]+([.-][a-z0-9]+)*$, ≤ 32
    public int Database { get; set; }                                  // 0..255
    public string? ClientName { get; set; }                            // ≤ 64, [A-Za-z0-9._-]
    public RedisStartupConnectMode StartupConnectMode { get; set; } = RedisStartupConnectMode.Block;
    public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(5);     // 1s..60s
    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(10);    // 100ms..5min
    public TimeSpan MaxPollInterval { get; set; } = TimeSpan.FromMilliseconds(100); // 10ms..5s
    public TimeSpan ClaimIdleTime { get; set; } = TimeSpan.FromSeconds(60);     // 5s..1h
    public TimeSpan ClaimInterval { get; set; } = TimeSpan.FromSeconds(5);      // 1s..ClaimIdleTime
    public int MaxDeliveryCount { get; set; } = 20;                             // 2..1000
    public int MaxMessageBytes { get; set; } = 1_048_576;                       // 1 KiB..64 MiB
    public TimeSpan TrimInterval { get; set; } = TimeSpan.FromSeconds(30);      // Zero ⇒ tắt; hoặc 5s..1h
    public long? DeadLetterMaxLength { get; set; }                              // null ⇒ không trim DLQ; 1000..1e9 (xấp xỉ)
    public TimeSpan HealthInterval { get; set; } = TimeSpan.FromSeconds(10); }  // 1s..5min
```
- Setter đặt sau `Start` thì ném `InvalidOperationException`; giá trị ngoài khoảng thì ném `ArgumentOutOfRangeException`. Kiểm chéo lúc `Start`:
  - `ClaimInterval ≤ ClaimIdleTime / 2`;
  - `HeartbeatGranularity = ClaimIdleTime / 3`; heartbeat phủ mọi id mình sở hữu mà chưa ACK (R10-4);
  - `BacklogPolicy = FailFast`; `EndPoints` chứa `=` ⇒ lỗi; tên contract/endpoint chứa `{` hoặc `}` ⇒ lỗi (R10-13);
  - credential không có TLS mà thiếu `AllowPlaintextCredentials` ⇒ `MessagingConfigurationException`.
- Đăng ký bằng `messaging.AddTransport<RedisTransport>("redis", t => t.EndPoints("localhost:6379"))`.
- `ConfigurationOptions` của SE.Redis được dựng trong bộ nhớ. Password lấy từ provider **một lần** lúc `Start`. Không bao giờ gọi `ToString()`/`ToString(true)`, và không bao giờ log `ConfigurationOptions`.

### 7.2 Key và mapping
- Contract stream là `{p}:{c:<type>/v<n>}`, endpoint stream là `{p}:{e:<ep>}`, DLQ là `{p}:{e:<ep>}:dlq`. Tổng độ dài key không vượt quá 512 byte UTF-8, nếu vượt thì ném `MessagingConfigurationException`.
- Tên group là tên endpoint. Tên consumer là `aster-<32hex>`, sinh ngẫu nhiên mỗi lần `Start`.
- Field của entry:
  - `id`, `type`, `ver`, `ct`, `created` (ISO-8601 dạng round-trip), `corr`, `cause`, `tp`, `ts`, `tenant`, `pk`, `rt`/`irt` (cố định nhưng không dùng);
  - header của người dùng có dạng `h:<name>`, tối đa 64 header;
  - `body` (bytes).
- Field lạ hoặc thiếu field bắt buộc thì message bị dead-letter với reason `rejected`. Header `aster-*` lạ bị bỏ (§6.3 của Pha 4).

### 7.3 Hành vi
| Thao tác | Hành vi |
|---|---|
| `Provision` | `XGROUP CREATE <stream> <ep> $ MKSTREAM` cho stream của endpoint và cho mỗi contract stream; bỏ qua lỗi `BUSYGROUP`; có lưu vết để idempotent. Gọi lại với tập contract khác ⇒ `MessagingConfigurationException` (giống contract test). |
| `Publish` | `XADD <contract stream> * …` có timeout `PublishTimeout` ⇒ `Confirmed=true`, `Routed=true`. Mất kết nối ⇒ `TransportUnavailableException`. |
| `Send` | Kiểm tra stream endpoint có group (cache dương 5 phút, cache âm 1 s). Không có ⇒ `Routed=false`, không `XADD`. |
| `PublishBatch` | Pipeline các `XADD` (fire tất cả rồi chờ cả nhóm); kết quả từng item theo I2. |
| Đọc | Mỗi (endpoint, stream) có một vòng `XREADGROUP GROUP <ep> <consumer> COUNT <prefetch ?? 16> STREAMS <s> >`; trả rỗng ⇒ chờ (1 ms rồi nhân đôi, tối đa `MaxPollInterval`), có message ⇒ đặt lại về 0. Song song tối đa `ConcurrentMessageLimit ?? 1` handler mỗi endpoint. |
| Thành công | `XACK`. |
| Stop/abandon | Không ACK, message nằm lại trong PEL. |
| Heartbeat | Trong lúc handler chạy, mỗi `ClaimIdleTime/3` chạy `XCLAIM <s> <ep> <me> 0 <id> JUSTID`. |
| Giao lại | Mỗi `ClaimInterval` chạy `XAUTOCLAIM <s> <ep> <me> ClaimIdleTime 0-0 COUNT 100`; `DeliveryCount` lấy từ `XPENDING` (dạng range). Lớn hơn `MaxDeliveryCount` ⇒ dead-letter với reason `delivery-limit`. |
| Dead-letter | `XADD <dlq>` gồm các field gốc, `aster-dead-letter-reason`, `aster-exception-type` (nếu `RecordExceptionType`), `aster-original-stream` và `aster-original-id`, rồi `XACK`. `XADD` vào DLQ lỗi ⇒ không ACK, thử lại theo backoff 1 s tới 30 s và health chuyển `Degraded`. |
| Trim | Mỗi `TrimInterval`, theo ADR-029 §6. DLQ có `DeadLetterMaxLength` ⇒ `XTRIM MAXLEN ~`. |
| Admin | `Inspect` (`XRANGE`, trả `DeadLetterMessageInfo`, không có body); `Requeue` (`XADD` vào stream endpoint, bỏ các field `aster-dead-letter-*`, rồi `XDEL`). Một endpoint chỉ có một thao tác admin tại một thời điểm. |
| Health | Kết nối và lần ping gần nhất ≤ 2 × `HealthInterval` ⇒ `Healthy`. Đang reconnect hoặc DLQ bị chặn ⇒ `Degraded`. Đã stop hoặc lỗi fatal ⇒ `Unhealthy`. Description là mã cố định. |

### 7.4 Capabilities
- Giá trị: `PublisherConfirms=true`, `Durable=true`, `Prefetch=true`, `ConcurrentConsumers=true`, `MaxPayloadBytes = MaxMessageBytes − 8192`, `MaxHeaderCount = 64`, `MessagingSystem="redis"`.
- Các capability còn lại đều `false`.
- Endpoint có `RedeliveryIntervals` hoặc `Temporary` ⇒ runtime ném `UnsupportedTransportCapabilityException` (như hiện tại). Request client trỏ tới transport này cũng ném exception đó.

### 7.5 Logging (EventId 2800–2999) và seam
- Log: 2801 kết nối/mất kết nối (không có endpoint/host), 2810 dead-letter (endpoint, `MessageId`, reason), 2811 DLQ bị chặn, 2820 trim (stream count, số entry đã xoá), 2830 claim (endpoint, số lượng).
- Seam: `internal sealed class RedisTestHooks { Func<string,Task>? BeforeAck; Func<Task>? BeforeDeadLetterAdd; Action<string>? OnAutoClaim; Action<string>? OnHeartbeat; Action<int>? OnTrim; }` và `internal Task RunClaimOnceAsync()`, `internal Task RunTrimOnceAsync()`.

### 7.6 Contract suite: whitelist skip của Redis (`RedisContractSkipWhitelist`, chốt ở W3 theo bằng chứng)
| Test gốc | Lý do | Test thay thế bắt buộc |
|---|---|---|
| `Queue_Full_PublishWaits_ResumesAfterConsume`, `…_CancellationUnblocks` | Không có backpressure kiểu bounded queue | — (capability) |
| `Stop_QueuedNotStarted_Discarded` | Entry nằm lại PEL hoặc stream rồi được giao lại | `Redis_Stop_QueuedNotStarted_RedeliveredAfterRestart` |
| `Provision_Idempotent_SameSet_NoDuplicateBindings` | Sentinel đi qua stream khác nên không có thứ tự giữa các stream | `Redis_Provision_Idempotent_SameSet_NoDuplicateGroups` |

**Cấm skip:** roundtrip, header/metadata, fan-out, `Send_*`, ack, dead-letter (reason/exception type), abandon khi stop, `DeliveryCount_IsOne`, concurrency limit, `Ordering_Limit1_PreservesFifo` (một stream, concurrency 1), mọi test về vòng đời, `Publish_ReservedHeaderPrefix_Throws`. Có thêm meta-test `Redis_SkipWhitelist_Exact` và `Redis_EveryReplacementExists`, giống Kafka.

## 8. Telemetry và logging bổ sung
- Thêm instrument mới `aster.messaging.publish.batch_size` (Histogram<int>, `{message}`). Tag thuộc tập `{messaging.system, aster.transport.name, messaging.operation.name ∈ {publish, dispatch}}`. Meter là `Aster.Messaging` (runtime) hoặc `Aster.Messaging.Persistence` (dispatcher).
- Các giá trị `messaging.system` mới là `"redis"`. Store PostgreSQL và Mongo dùng chung span và metric outbox hiện có, nên không thêm tag.
- EventId mới:
  - runtime 2190 (batch partial failure);
  - persistence 3060–3065 (`3060` Info bật concurrency, `3061` Warning batch mark lỗi, `3062` Warning batch mark mất lease, `3063` Warning thiếu `IOutboxBatchStore`, `3064` Warning lệch số kết quả batch, `3065` Debug thống kê mỗi pass không payload);
  - Kafka 2421 (Debug thống kê bộ đếm consumer định kỳ/khi dừng, không payload);
  - PostgreSQL 3500–3599;
  - Mongo 3600–3699;
  - Redis 2800–2999.
- `LogPrivacyTests` cho mỗi package mới dùng sentinel `ASTER-SECRET-SENTINEL` đặt trong payload, header, tenant, password (Redis/PG/Mongo connection) và `PostgresException.Detail`. Phạm vi kiểm tra: log, scope, `Exception.ToString`, span, metric, `lastError`, `Inspect`.

## 9. Tài liệu (F)
- `docs/guide/11-tai-cao.md` (tiếng Việt), gồm các phần:
  - khi nào nên tăng `MaxPublishConcurrency` và `BatchSize`;
  - công thức lease: `LeaseDuration > 2 × PublishTimeout`, và item chỉ được bắt đầu khi `elapsed + PublishTimeout < LeaseDuration − margin`;
  - cảnh báo về thứ tự (bảng trước/sau) và cách opt-out;
  - công thức Kafka `linger`/`batch`/`compression` (lz4/zstd), kèm đánh đổi độ trễ;
  - RabbitMQ: `PublisherChannelCount` cộng `IBatchPublishEndpoint`, và kết quả S4;
  - inbox `CheckFirst` (khi nào có lợi, khi nào không);
  - pool kết nối: Npgsql `Max Pool Size ≥ MaxPublishConcurrency + 4`, SQL Server `Max Pool Size`, MongoDB `maxPoolSize`;
  - Redis: `MaxPollInterval` và độ trễ, `ClaimIdleTime` so với thời gian của handler, trim;
  - cách chạy load harness và cách đọc kết quả;
  - **không có con số tuyệt đối**, chỉ link tới các báo cáo load.
- `docs/site/articles` thêm `persistence-postgresql.md`, `persistence-mongodb.md`, `transports-redis.md` và `high-throughput.md`.
- Cập nhật các trang `outbox-inbox`, `transports-kafka`, `transports-rabbitmq`, `delivery-semantics` (ordering, batch), `observability`, `security` (secret của Redis/PG/Mongo, `Include Error Detail`), `known-limitations`, `migration-guide` (rc.1 → rc.2) và `toc.yml`.
- `docs/guide/README.md` thêm mục 11.
- Các test `DocPresence_*` được Coordinator cập nhật ở cổng W4: 18 → 22 article. `DocLint` (không được tuyên bố exactly-once) áp dụng cho mọi file mới.

## 10. Wave, lane, quyền sở hữu file (tối đa 2 lane song song)

Áp dụng quy tắc vận hành của `tasks-p6-p9.md` (worktree theo lane, mỗi file một owner, Coordinator sở hữu mọi csproj, CPM, slnx, `*.Contracts.cs`, `*TestHooks.cs`, khung `PublicAPI.*`, các architecture test, `eng/frozen-tests.sha256`). Gate giữa các wave: architect + security (0 P0/P1) + QA.

| Wave | Lane | Sở hữu (ghi được) |
|---|---|---|
| **W0** | Coordinator | **R10-7: tách package `Aster.Messaging.Persistence`** (dời `OutboxDispatcher*`, options và telemetry/log của dispatcher; `[TypeForwardedTo]`; xoá extension cũ; ghi `*REMOVED*`; CHANGELOG; mục trong migration-guide), phải xong trước W2. Ngoài ra: mục §0.3, §0.4; mọi csproj/slnx mới; stub public API của §1, §5.1, §6.1, §7.1 (thân là `throw new NotImplementedException("Planned: <lane>")`, kèm XML doc và Unshipped); seam (`OutboxDispatcherTestHooks` + `Func<IReadOnlyList<OutboxLeaseRef>,Task>? BeforeBatchMark`, `Action<Guid>? OnItemStarted`; `RedisTestHooks`; `MongoTestHooks { Func<Task>? BeforeCommit; Action<int>? OnClaimRound; }`; `PostgreSqlTestHooks { Func<Task>? BeforeClaimCommit; }`); IVT; `Program.cs` của Comparison (gọi `MediatorParity`/`MappingParity`); khung `ColdStart` (`[ColdStartCase]`), khung `LoadHarness` (`[LoadScenario]`, CLI, histogram, đo lường); khung conformance kit (các lớp abstract **chưa có test**); **spike S1–S7** (§10.1) |
| **W1** | `w1-bench-mediator` | `tests/Benchmarks/Aster.Benchmarks.Comparison/Mediator*.cs`, `MediatorParity.cs`; toàn bộ `Comparison.Foundatio/**` và `Frameworks/**` (trừ csproj); `ColdStart/ColdStartMediatorCases.cs` |
| | `w1-bench-mapping` | `Comparison/Mapping*.cs`, `MappingParity.cs`, `ParityAssertions.cs`; `MappingModels/**` (trừ csproj); `ColdStart/ColdStartMappingCases.cs`; `eng/scripts/mapster-regen.ps1` |
| **W2** | `w2-load-harness` | `tests/Load/Aster.LoadHarness/Scenarios/{RabbitMq,Kafka,SqlServer}/**`, `Reporting/**`; `eng/scripts/load.ps1`; `docs/benchmarks/load-before-<sha>.md` |
| | `w2-throughput-core` | `Aster.Messaging/MessagingRuntime.cs` (phần batch), `Aster.Messaging/BatchPublishing.cs` (mới), `AsterMessagingServiceCollectionExtensions.cs` (chỉ dòng đăng ký mới); `src/Messaging/Aster.Messaging.Persistence/**` (dispatcher đã được tách ở W0; trừ csproj, Contracts, TestHooks); `Persistence.EFCore/InboxConsumeMiddleware.cs`, `PersistenceLog.cs`; `Persistence.SqlServer/SqlServerOutboxStore.cs`, `AsterSqlServerMessagingServiceCollectionExtensions.cs`; `Transport.Kafka/KafkaTransport.cs`, `KafkaValidation.cs`, `KafkaTransportLog.cs`; `Transport.RabbitMQ/RabbitMqTransport.cs`, `RabbitMqTransportLog.cs`; test mới §11 |
| **W3** | `w3-postgres` | `src/Messaging/Aster.Messaging.Persistence.PostgreSql/**` (trừ csproj, Contracts, TestHooks); `Persistence.EFCore/AsterMessagingModelBuilderExtensions.cs`, `Sagas/SagaEntityConfiguration.cs`, `Sagas/EfCoreSagaStore.cs`, `Entities.cs` (chỉ thêm, nếu cần); `eng/Aster.Messaging.Migrations.Design/*PostgreSql*.cs`; `tests/Shared/**` (các test conformance); `tests/Integration/SqlServer/…/SqlServerConformanceTests.cs` (mới); test PG; `LoadHarness/Scenarios/PostgreSql/**` |
| | `w3-redis` | `src/Messaging/Aster.Messaging.Transport.Redis/**` (trừ csproj, Contracts, TestHooks); test Redis; `LoadHarness/Scenarios/Redis/**` |
| **W4** | `w4-mongodb` | `src/Messaging/Aster.Messaging.Persistence.MongoDb/**` (trừ csproj, Contracts, TestHooks); test Mongo (gồm `MongoConformanceTests.cs`); `LoadHarness/Scenarios/MongoDb/**` |
| | `w4-measure-docs` | `docs/guide/11-tai-cao.md`, `docs/guide/README.md`, `docs/site/articles/**`, `docs/benchmarks/report-p10.md`, `load-after-<sha>.md`, ghi chú đầu `report-p6.md` |
| **W5** | Coordinator | Version `rc.2`, chuyển Unshipped → Shipped, `CHANGELOG.md`, `README.md`, `DocPresence`, chạy xác minh đầy đủ, Delivery Package |

- **Cửa sổ đo (W4).** Lane `w4-measure-docs` viết docs trước. Benchmark BDN, cold start và load "after" **chỉ chạy sau khi lane `w4-mongodb` đã merge**, trên máy rảnh (`dotnet build-server shutdown`, không có lane hay build nào khác). Coordinator mở cửa sổ đo và ghi lại vào Decision Log.
- **Đo "before" (W2).** Lane `w2-load-harness` đo trên base của worktree, tức là W1 đã merge và **chưa** có throughput-core. Hai lane W2 phải chạy load/test Docker **lần lượt**; Coordinator xếp lịch.
- Hai lane trong cùng wave không phụ thuộc compile vào nhau: mọi kiểu dùng chéo đã có stub từ W0.

### 10.1 Spike W0 (kết quả ghi Decision Log; spike fail thì dừng và điều chỉnh thiết kế trước W1)
| # | Spike | Tiêu chí pass |
|---|---|---|
| S1 | Foundatio.Mediator 1.3.3 build trong `Comparison.Foundatio` với SDK 11 | build sạch với `TreatWarningsAsErrors`; xác định property interceptor/`LangVersion` cần thiết (chỉ đặt cục bộ trong csproj đó) |
| S2 | WolverineFx 6.67.0 restore và chạy trên net10.0 với `DisableConventionalDiscovery` | `InvokeAsync` trả kết quả; ghi lại danh sách package bắc cầu |
| S3 | MassTransit 8.5.12 và Mapster 10.0.14 restore dưới NuGetAudit | ghi lại advisory nếu có (suppress cục bộ theo A13) |
| S4 | RabbitMQ.Client 7.3.0: 1000 `BasicPublishAsync` chồng nhau trên một channel có tracking | mọi publish đều confirm; consumer nhận đúng thứ tự; không có exception |
| S5 | MongoDB.Driver 3.14.1 với replica set 1 node từ Testcontainers.MongoDb; update hoặc `$expr` dùng `$$NOW` vẫn đi qua index | transaction commit; plan claim dùng `ix_claim` |
| S6 | API của SE.Redis 3.4.35: `StreamAutoClaim`, `StreamPending` (range), `StreamTrim` MINID, `StreamInfo`/`StreamGroupInfo`; hoặc `ExecuteAsync` thô | ghi lại API dùng cho từng lệnh |
| S7 | Npgsql EF 8.0.11/10.0.4/11.0.0 với EF 8.0.34/10.0.15/11.0.0 | restore và build cả 3 TFM, không có cảnh báo downgrade |

## 11. Test bắt buộc theo lane (tên đóng băng; được thêm test, không được bớt)

**W0 (Coordinator, Architecture):** `EverySrcProject_IsCoveredByTheAllowList` (cập nhật), `PublicSurface_PostgreSql_NoNpgsqlTypes`, `PublicSurface_Redis_NoStackExchangeTypes`, `PublicSurface_MongoDb_OnlyClientSessionHandle`, `BenchmarkPackages_AppearOnlyUnderBenchmarks`, `Wolverine_OnlyInFrameworksAndColdStart`, `MassTransit_RestoredMajorIs8`, `Mediator_ComparisonHasNoIterationSetup`, `MongoDb_NoGlobalBsonRegistration`, `MapsterGenerated_HeaderMatchesCpm`, `Testcontainers_OnlyUnderIntegrationLoadShared`, `FrozenPhase35Tests_Unchanged` (không đổi).

**w1-bench-mediator:**
- Chạy `--verify-parity` pass, và `--job dry --filter *Mediator*` / `*Foundatio*` / `*FrameworkReference*` pass.
- `ColdStart -- --runs 2 --case mediator.*` có exit 0 và mọi case đều có JSON.
- Mọi method benchmark đều có tên trong §2.1.

**w1-bench-mapping:**
- `--verify-parity` pass, gồm cả 5 lớp mới cùng Mapster và MapsterGenerated.
- `--job dry --filter *Mapping*` pass, và `ColdStart -- --runs 2 --case mapping.*` pass.
- Báo cáo nháp có ma trận `n/a`.
- `mapster-regen.ps1` chạy lại không tạo diff (idempotent).

**w2-load-harness:**
- Unit test của harness (project `tests/Load/Aster.LoadHarness.Tests` thuộc lane này): `Histogram_Percentiles_WithinOnePercent`, `Cli_InvalidArgs_Exit2`, `Cli_UnimplementedMode_Exit3`, `Run_MissingMessage_MarkedFailed`, `Report_ContainsEnvironmentAndLimits`.
- Chạy thật mọi kịch bản `w2-load` ở §3.2, mỗi kịch bản 3 lần, có kết quả `before`.

**w2-throughput-core:**
- `Persistence.EFCore.Tests`, dùng fake store/publisher và `FakeTimeProvider`:
  - `Dispatcher_Concurrency1_IdenticalCallSequenceToBaseline`
  - `Dispatcher_ConcurrencyN_NeverExceedsN_InFlight`
  - `Dispatcher_SamePartitionKey_ClaimOrderPreserved`, `Dispatcher_SamePartitionKey_FailureMidLane_RestReleased`
  - `Dispatcher_NoBatchStore_ConcurrencyIgnored_Warns3063`, `Dispatcher_SafetyMargin_MaxOf1sOr10Percent_ElapsedFromBeforeClaim`
  - `Dispatcher_NativeBatch_ChunksSequentialPerTransport`
  - `Dispatcher_LeaseBudget_NoStartAfterDeadline_RemainingReleased`
  - `Dispatcher_TransportUnavailable_StopsNewWork_ReleasesUnstarted`
  - `Dispatcher_PerItemOutcome_MatchesSequentialTable` (theory phủ đủ các dòng §4.2)
  - `Dispatcher_BatchMarkLost_RecordsLeaseLostOnlyForLost`
  - `Dispatcher_BatchMarkThrows_NoReschedule_LeaseLost`
  - `Dispatcher_Stop_InFlightCompleted_MarksFlushed_UnstartedReleased`
  - `Dispatcher_NoBatchStore_FallsBackToSingleMark`
  - `Options_MaxPublishConcurrency_OutOfRange_Throws`
- `Messaging.Tests`:
  - `BatchPublish_ValidationFailure_NothingSent`
  - `BatchPublish_DuplicateMessageId_Throws`
  - `BatchPublish_MixedTransports_Throws`
  - `BatchPublish_PartialFailure_ThrowsWithIndexes_NoPayloadInMessage`
  - `BatchPublish_NonNativeTransport_SequentialFallback`
  - `BatchPublish_Telemetry_NSpans_BatchSizeHistogram`
  - `Metrics_BatchSize_TagsBounded`
- `Kafka.Tests`:
  - `ProducerConfig_Defaults_IdenticalToRc1`
  - `ProducerTuning_Bounds_Validated`
  - `ProducerBatchSize_ExceedsMaxMessageBytes_StartFails`
  - `ClientProperties_TuningKeys_Forbidden`
  - `KafkaBatch_PerItemErrors_MapLikeSingle`
- Kafka IT: `Kafka_PublishBatch_AllConfirmed_PartitionOrderPreserved`, `Kafka_PublishBatch_UnknownTopicSend_ItemUnroutable`.
- RabbitMQ IT:
  - `RabbitMq_PublishBatch_AllConfirmed_QueueOrderPreserved`
  - `RabbitMq_PublishBatch_SendUnroutable_ItemRoutedFalse`
  - `RabbitMq_PublishBatch_ConnectionDrop_UnfinishedItemsUnavailable` (`Disruptive`)
  - `RabbitMq_PublishBatch_ConfirmsDisabled_AllNotConfirmed`
  - `RabbitMq_PublishBatch_NackAndReturnAtKnownIndexes_Exact`, `RabbitMq_PublishBatch_Timeout_ChannelResetBeforeGateRelease`
- SqlServer IT (file mới `Phase10ThroughputTests.cs`):
  - `MarkPublishedBatch_MixedValidAndStale_ReturnsOnlyLost`
  - `MarkPublishedBatch_SameEffectsAsSingle`
  - `MarkPublishedBatch_PaddingRowsNeverMatch`
  - `Dispatcher_ConcurrencyN_EndToEnd_AllPublishedOnce_NoLoss`
  - `Dispatcher_CrashAfterConfirmBeforeBatchMark_DuplicateNotLoss`
  - `Inbox_CheckFirst_Duplicate_NoTransactionOpened`
  - `Inbox_CheckFirst_RaceBothPass_InsertDecides`
  - `LogPrivacy_BatchPaths_NoSentinel`

**w3-postgres:**
- Conformance (cho cả SQL Server và PostgreSQL):
  - `Claim_SkipsLocked_NoDoubleClaim_Concurrent8`
  - `Claim_OrderByNextAttemptThenCreated`
  - `Claim_ExpiredLease_Reclaimable_AttemptIncremented`
  - `Mark/Reschedule/DeadLetter/Release_StaleToken_ReturnsFalse`
  - `MarkPublishedBatch_*` (×3, như SQL Server)
  - `Admin_Replay_OnlyDeadLettered`
  - `CancelScheduled_OnlyAllPending`
  - `Cleanup_NeverDeletesPendingLeasedDeadLettered`
  - `Statistics_Counts`
  - `Saga_ConcurrentEvents_NoLostUpdate`
  - `Saga_DuplicateStart_ConcurrencyException`
  - `Inbox_Duplicate_Suppressed`
  - `Inbox_ConsumerFails_RolledBack`
  - `Dispatcher_ConcurrencyN_EndToEnd_NoLoss`
- PostgreSQL:
  - `Migration_Initial_CreatesExpectedSchema`
  - `Migration_Idempotent`
  - `Model_DialectPostgreSql_NoSqlServerTypes`
  - `Model_DialectMismatch_StartFails`
  - `DateTime_AllWritten_KindUtc`
  - `Statistics_NoSeqScan_After20kAnalyze`
  - `DatabaseTarget_Mismatch_FailsClosed_NoNamesInError`
  - `ConflictRetry_40P01_RetriedThenFails`
  - `ConnectionString_IncludeErrorDetail_Forced_False`
  - `UniqueClassifier_23505_ByConstraint`
  - `LogPrivacy_PostgreSql_NoSentinel`
- EFCore: `ModelBuilder_LegacyOverload_EqualsSqlServerDialect` (khoá rằng model của SQL Server không đổi, bằng cách so snapshot migration SQL Server: **không** được sinh migration mới), `SagaStore_PostgreSql_VersionRotatesEachSave`.

**w3-redis:**
- Contract suite với whitelist (§7.6) và 2 meta-test.
- Unit:
  - `Keys_HashTagged_Deterministic`
  - `Keys_TooLong_Throws`
  - `EndPoints_WithCredential_Rejected`
  - `Plaintext_Credential_WithoutTls_StartFails`
  - `Options_Bounds`
  - `Mapper_RoundTrip_AllFields`
  - `Mapper_UnknownOrMissingField_Rejected`
  - `TrimMath_MinIdAcrossGroups`
  - `Configuration_NeverToString` (dựa trên analyzer/grep)
- IT:
  - `Redis_Stop_QueuedNotStarted_RedeliveredAfterRestart`
  - `Redis_Provision_Idempotent_SameSet_NoDuplicateGroups`
  - `Redis_CrashedConsumer_AutoClaimed_DeliveryCountIncremented`
  - `Redis_LongHandler_HeartbeatPreventsSteal`, `Redis_PrefetchedNotStarted_NotStolen`
  - `Redis_DelConsumer_AtomicWithPendingCheck`, `Redis_EvictionPolicy_NotNoEviction_Warns`
  - `Redis_MaxDeliveryCount_DeadLetteredDeliveryLimit`
  - `Redis_DeadLetter_AddThenAck_CrashBetween_DuplicateInDlqNotLoss`
  - `Redis_Trim_NeverRemovesPendingOrUnread`
  - `Redis_Trim_NoGroups_StreamEmptied`
  - `Redis_Send_UnknownEndpoint_RoutedFalse_NegativeCache1s`
  - `Redis_DlqAdmin_Inspect_NoBody`
  - `Redis_DlqAdmin_Requeue_Delivered`
  - `Redis_PublishBatch_AllConfirmed`
  - `Redis_Capabilities_RedeliveryOrTemporary_StartFails`
  - `Redis_Health_ReconnectDegraded`
  - `Redis_Outbox_Dispatcher_EndToEnd` (SQL Server outbox → Redis)
  - `LogPrivacy_Redis_PasswordAndPayload_NoSentinel`

**w4-mongodb:**
- Conformance (Mongo subclass).
- Unit: `Options_Bounds`, `Document_RoundTrip_GuidStandard`, `Enqueue_NoTransaction_Throws`, `Enqueue_ForeignClientSession_Throws`.
- IT:
  - `Startup_Standalone_FailsFast`
  - `Enqueue_AbortedTransaction_NoOutboxDocument`
  - `Enqueue_Committed_AtomicWithBusinessDocument`
  - `Claim_TwoDispatchers_NoDoubleClaim_SharedTokenPerBatch`
  - `Claim_Contention_UpToThreeRounds`
  - `Inbox_Duplicate11000_Suppressed`
  - `Inbox_ConsumerThrows_Aborted_NoInboxDocument`
  - `Inbox_CheckFirst_Mongo_UsesMajorityPrimary`, `Inbox_CheckFirst_Mongo_RaceBothPass_InsertDecides`
  - `Inbox_CommitUnknownResult_Retried`
  - `Saga_SameTransactionAsInbox`
  - `Saga_VersionConflict_ConcurrencyException`
  - `Ttl_PartialPublishedOnly_IndexSpec`
  - `Ttl_RetentionChanged_CollMod`
  - `Indexes_Missing_CreateIndexesFalse_StartFails`
  - `Statistics_NoCollScan_Explain`
  - `LogPrivacy_Mongo_NoSentinel`

**w4-measure-docs:** `DocLint_NoExactlyOnceClaims` (với các file mới), docfx `--warningsAsErrors` sạch, các báo cáo có đủ mục bắt buộc, và `report-p6` có ghi chú superseded.

## 12. Lệnh xác minh
```powershell
dotnet build Aster.slnx -c Release                                    # Compile (warnings = errors), 3 TFM
dotnet test Aster.slnx -c Release --filter "Category!=Integration&Category!=Disruptive"   # Unit + Architecture + Contract(InMemory)
dotnet test tests/Architecture/Aster.Architecture.Tests -c Release
pwsh eng/scripts/test-integration.ps1 -Project PostgreSql|MongoDb|Redis|SqlServer|RabbitMQ|Kafka -Framework net8.0|net10.0|net11.0
pwsh eng/scripts/test-integration.ps1 -Category Disruptive
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --verify-parity
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --job dry --filter *       # smoke
pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks.Comparison      # báo cáo (chỉ trong cửa sổ đo)
pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks.Frameworks
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.ColdStart -- --runs 20
pwsh eng/scripts/load.ps1 -Scenario all -Repeat 3                     # load before/after
pwsh eng/scripts/package-smoke.ps1                                    # gồm 3 package mới
dotnet tool run docfx docs/site/docfx.json --warningsAsErrors
```
Báo cáo theo 7 mức (Compile, Unit, Architecture, SQL/Mongo/Redis Testcontainers, Broker, Benchmark/Load, Docs). Mức nào thiếu Docker thì ghi **Not run**.

## 13. Rủi ro, failure mode, Gate 2

| # | Rủi ro | Giảm thiểu | Test |
|---|---|---|---|
| R1 | Song song làm đảo thứ tự, người dùng không biết | Mặc định `C=1`; Info 3060; key lane; doc | `Dispatcher_SamePartitionKey_ClaimOrderPreserved` |
| R2 | Batch mark trễ hơn lease, dẫn tới trùng | Budget khi bắt đầu; flush ≥ 100 hoặc khi rảnh; I1 | `Dispatcher_LeaseBudget_*`, `…CrashAfterConfirmBeforeBatchMark…` |
| R3 | Overlap publish trên một channel RabbitMQ không an toàn | Spike S4; fallback tuần tự | `RabbitMq_PublishBatch_*` |
| R4 | Store không an toàn khi gọi đồng thời | Doc bắt buộc; mỗi lời gọi một connection | `Dispatcher_ConcurrencyN_EndToEnd_*` |
| R5 | Pool cạn khi C lớn | Doc pool ≥ C+4; `CompletionTimeout` | Load `outbox.*` với C=32 |
| R6 | Kafka tuning qua `ClientProperties` của rc.1 bị chặn (breaking) | CHANGELOG "Changed"; message lỗi chỉ tới property mới | `ClientProperties_TuningKeys_Forbidden` |
| R7 | Dialect sai giữa model và store (PG) | Annotation + validator lúc start | `Model_DialectMismatch_StartFails` |
| R8 | `timestamptz` với `Kind=Unspecified` ném lỗi khi chạy | Bất biến Kind=Utc + test | `DateTime_AllWritten_KindUtc` |
| R9 | Thay đổi EFCore làm lệch model SQL Server | Overload cũ ≡ SqlServer; không có migration mới | `ModelBuilder_LegacyOverload_EqualsSqlServerDialect` |
| R10 | Mongo standalone làm mất tính nguyên tử | Fail fast lúc start | `Startup_Standalone_FailsFast` |
| R11 | Mongo commit không rõ kết quả, dẫn tới double-commit | Retry commit (idempotent theo driver) | `Inbox_CommitUnknownResult_Retried` |
| R12 | Session của client khác, dẫn tới ghi sai cluster | Guard `ReferenceEquals` | `Enqueue_ForeignClientSession_Throws` |
| R13 | Redis trim xoá entry chưa đọc | MINID an toàn; không dùng MAXLEN cho stream chính | `Redis_Trim_NeverRemovesPendingOrUnread` |
| R14 | Handler dài bị claim song song | Heartbeat `XCLAIM JUSTID` | `Redis_LongHandler_HeartbeatPreventsSteal` |
| R15 | Lộ password Redis qua `ConfigurationOptions.ToString` | Cấm gọi; test grep | `Configuration_NeverToString`, `LogPrivacy_Redis_*` |
| R16 | Failover Redis làm mất message đã ACK | Ghi doc trung thực; không tuyên bố bền tuyệt đối | Docs review |
| R17 | Generator/convention của đối thủ quét nhầm fixture | Cô lập assembly; tên `*Processor` | `--verify-parity` |
| R18 | MassTransit bị nâng lên v9 thương mại | Test major = 8 | `MassTransit_RestoredMajorIs8` |
| R19 | Số liệu laptop bị hiểu là capacity | Mục Limits bắt buộc; không đưa số vào README | Review báo cáo |
| R20 | Tách dispatcher (R10-7) làm vỡ binary của caller rc.1 | `[TypeForwardedTo]` cho options; extension mới, cũ bị xoá; CHANGELOG + migration-guide | `PublicApi` `*REMOVED*`, `MongoDb_DoesNotReferenceEfCore`, `OutboxDispatcherOptions_ForwardedFromEfCore` |
| R21 | Interceptor của Foundatio cần LangVersion/SDK đặc thù | Spike S1, chỉ cục bộ | build CI |

**Gate 2 (hands-off: tự chốt, ghi Decision Log):**
- **G1.** Mặc định `MaxPublishConcurrency=1`: chọn an toàn thay vì nhanh.
- **G2.** "Inbox batch dedupe" được hiện thực dưới dạng `CheckFirst` theo từng message, vì runtime chưa có batch consume. Batch consume vào backlog.
- **G3.** Saga PostgreSQL dùng version do ứng dụng sinh, không dùng `xmin`.
- **G4.** Cleanup Mongo dùng TTL, mặc định tắt.
- **G5.** Redis không có delayed delivery/redelivery hay request/reply; Cluster/Sentinel chưa được test.
- **G6.** Mapster.Tool: sinh rồi commit.
- **G7.** Cold start dùng harness riêng thay cho BDN.

Không cần người dùng quyết định nghiệp vụ nào. Điểm dừng cứng chỉ xảy ra khi: advisory chạm package runtime, spike S4/S5/S7 fail mà không có fallback, hoặc vượt `maxAutoFixRounds`.
