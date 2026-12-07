# 10 — Hiệu năng, Benchmark & Giới hạn đã biết

> **Cập nhật Phase 11 (`1.0.0-rc.3`) & Phase 10 (`1.0.0-rc.2`):** Số đo **Phase 11 (`1.0.0-rc.3`)** (quét `prefetch 64..1024` trên `rabbitmq.e2e` đạt `22.2k msg/s` / `p50 197.9 ms`, `outbox.*.enqueue-batch`, `inbox.sqlserver` `ADR-037`, `A4` `Newtonsoft`, so sánh RabbitMQ thật C1/C2 vs `MassTransit`/`Wolverine`, và tối ưu `ColdStart`/`Mediator`) nằm tại [`docs/benchmarks/report-p11.md`](../benchmarks/report-p11.md). Số đo **Phase 10 (`1.0.0-rc.2`)** (Mediator `ResolveOnce`/`ScopePerRequest`/`Foundatio`/`Wolverine`, Mapping 7 kịch bản, Cold Start, Messaging `A1`–`A4`/`B1`–`B2`, và Load Harness nền) nằm tại [`docs/benchmarks/report-p10.md`](../benchmarks/report-p10.md) (xem thêm mục lục [`docs/benchmarks/README.md`](../benchmarks/README.md) và hướng dẫn tải cao [`11-tai-cao.md`](11-tai-cao.md)). Phần `MediatorComparisonBenchmarks` bên dưới từ `report-p6.md` đã bị thay thế theo ADR-024 (do artefact `InvocationCount=1`).

Tài liệu này tóm tắt số đo benchmark của bản `1.0.0-rc.1`, các giới hạn kỹ thuật của bản `1.0.0-rc.1`, và các tham số có sẵn trong code giúp tinh chỉnh khi tải cao.

---

## 1. Tóm tắt kết quả Benchmark (`docs/benchmarks/report-p6.md`)

Toàn bộ số liệu dưới đây giữ **nguyên văn** từ báo cáo BenchmarkDotNet trong [`docs/benchmarks/report-p6.md`](../benchmarks/report-p6.md) (không làm tròn lại).

- **Môi trường đo:** BenchmarkDotNet `0.15.8`, Windows 11 (`10.0.26300.10075`, X64), 13th Gen Intel Core i7-13700H 2.40GHz (14 physical / 20 logical cores), 31.7 GiB RAM, .NET SDK `11.0.100`, Runtime `.NET 10.0.12` (`10.0.1226.42308`), `DefaultJob`, Balanced power plan.
- **Phiên bản so sánh:** ASTER `21a2616` (`1.0.0-rc.1`), MediatR `12.5.0`, Mediator `3.0.2` (`Mediator.SourceGenerator` + `Mediator.Abstractions`), AutoMapper `14.0.0`, Riok.Mapperly `4.3.1`.
- **Quy tắc diễn giải:** Chỉ kết luận nhanh hơn ("faster") khi hai khoảng `Mean ± Error` **không chồng lấn**; ngược lại coi là không có khác biệt có ý nghĩa thống kê.

### A. So sánh Mediator (`MediatorComparisonBenchmarks`)

> **Lưu ý phương pháp đo:** Do tạo/hủy `IServiceScope` mỗi lần lặp (`[IterationSetup]`/`[IterationCleanup]`), BenchmarkDotNet ép `InvocationCount=1, UnrollFactor=1`, nên `Mean` chứa chi phí timer theo từng lần gọi (microsecond) và đa số khoảng chồng lấn. Chỉ dùng cột **`Allocated`** để so sánh cho suite này; tốc độ nanosecond thực tế xem ở bảng *Hot Path trước/sau tối ưu* bên dưới.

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

- **Kết luận cấp phát (Allocation):** ASTER cấp phát ít hơn MediatR `12.5.0` ở mọi kịch bản (`168` vs `264 B`, `400` vs `648 B`, `48` vs `440 B`). `Mediator 3.0.2` cấp phát ít hơn ở `Send` (`88` vs `168 B`, `368` vs `400 B`); ASTER cấp phát ít hơn ở `Publish` (`48` vs `112 B`). Module sinh bởi Source Generator loại bỏ reflection scan khi khởi động (không làm thay đổi allocation từng lần gọi).

### B. So sánh Mapping — Flat DTO 10 properties (`MappingFlatComparisonBenchmarks`)

| Method | Mean | Error | StdDev | Ratio | Allocated |
|---|---:|---:|---:|---:|---:|
| `AsterRuntime` | 18.227 ns | 0.2340 ns | 0.2189 ns | 1.81 | 104 B |
| `AsterGenerated` | 15.425 ns | 0.3351 ns | 0.6921 ns | 1.53 | 104 B |
| `AsterGeneratedDirect` | 8.858 ns | 0.0967 ns | 0.0904 ns | 0.88 | 104 B |
| `AutoMapper` | 39.279 ns | 0.5130 ns | 0.4798 ns | 3.91 | 104 B |
| `Mapperly` | 9.629 ns | 0.2156 ns | 0.3356 ns | 0.96 | 104 B |
| `HandWritten` | 10.058 ns | 0.2604 ns | 0.2894 ns | 1.00 | 104 B |

### C. So sánh Mapping — Nested DTO 3 tầng + List 10 phần tử (`MappingNestedComparisonBenchmarks`)

| Method | Mean | Error | StdDev | Ratio | Allocated |
|---|---:|---:|---:|---:|---:|
| `AsterRuntime` | 161.36 ns | 3.158 ns | 4.216 ns | 1.78 | 928 B |
| `AsterInline` | 153.26 ns | 2.884 ns | 2.697 ns | 1.69 | 928 B |
| `AsterGenerated` | 116.67 ns | 1.532 ns | 1.358 ns | 1.29 | 928 B |
| `AsterGeneratedDirect` | 133.33 ns | 2.710 ns | 3.121 ns | 1.47 | 928 B |
| `AutoMapper` | 212.86 ns | 2.937 ns | 2.603 ns | 2.35 | 1144 B |
| `Mapperly` | 92.55 ns | 1.851 ns | 1.731 ns | 1.02 | 928 B |
| `HandWritten` | 90.64 ns | 1.776 ns | 1.661 ns | 1.00 | 928 B |

### D. Hot Path ASTER trước/sau tối ưu Phase 6–9 (`Aster.Benchmarks` vs baseline `bbf02f4`)

| Benchmark / Method | Baseline Mean | Baseline Error | Baseline Allocated | After Mean | After Error | After StdDev | After Allocated | Nhận xét |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `MediatorBenchmarks`: `Send_NoBehavior` (Transient) | 41.08 ns | 0.742 ns | 248 B | 29.51 ns | 0.355 ns | 0.332 ns | 168 B | Nhanh hơn (không chồng lấn); −80 B |
| `MediatorBenchmarks`: `Send_TwoBehaviors` (Transient) | 85.06 ns | 1.734 ns | 568 B | 66.27 ns | 0.789 ns | 0.738 ns | 400 B | Nhanh hơn (không chồng lấn); −168 B |
| `MediatorBenchmarks`: `Publish_TwoHandlers` | 37.63 ns | 0.627 ns | 48 B | 31.56 ns | 0.494 ns | 0.642 ns | 48 B | Nhanh hơn (không chồng lấn) |
| `MediatorBenchmarks`: `Send_NoBehavior_Singleton` | — | — | — | 29.88 ns | 0.629 ns | 0.903 ns | 144 B | Singleton baseline (0 behavior) |
| `MediatorBenchmarks`: `Send_TwoBehaviors_Singleton` | — | — | — | 65.47 ns | 1.167 ns | 1.092 ns | 328 B | Chi phí 2 behavior: 184 B (≤ 202 B) |
| `MappingBenchmarks`: `Flat DTO (10 properties)` | 19.63 ns | 0.452 ns | 104 B | 17.35 ns | 0.280 ns | 0.262 ns | 104 B | Nhanh hơn (không chồng lấn) |
| `MappingBenchmarks`: `Nested DTO + List (10 items)` | 157.19 ns | 3.046 ns | 792 B | 134.97 ns | 2.656 ns | 2.485 ns | 792 B | Nhanh hơn (không chồng lấn) |
| `MappingInlineBenchmarks`: `InlineNestedMaps=True` | — | — | — | 132.2 ns | 2.60 ns | 2.31 ns | 792 B | Nhanh hơn `False` (không chồng lấn) |
| `MappingInlineBenchmarks`: `InlineNestedMaps=False` | — | — | — | 138.3 ns | 1.54 ns | 1.44 ns | 792 B | Tham chiếu |

*(Số đo throughput broker RabbitMQ/Kafka và SQL Outbox backlog recovery được hoãn sang bản sau v1 và không có trong bộ micro-benchmark này.)*

---

## 2. Giới hạn đã biết (phiên bản `1.0.0-rc.1`)

Tóm tắt từ [`docs/site/articles/known-limitations.md`](../site/articles/known-limitations.md) và [`README.md`](../../README.md):

- **Ngữ nghĩa giao nhận:** Chỉ hỗ trợ **at-least-once** trên mọi transport (không cung cấp `exactly-once`). `IDeadLetterObserver` có thể bị gọi trùng cho cùng `MessageId` nên phải idempotent theo `(MessageId, RedeliveryCount, Reason)`.
- **Chưa hỗ trợ NativeAOT cho `Aster.Messaging`:** Runtime sử dụng `Type.MakeGenericType` lúc khởi động / đăng ký request client nên không tương thích NativeAOT ở v1.
- **Request / Reply:** `RequestOptions.MessageId` bị bỏ qua (luôn sinh mới). `ConsumeContext.Respond` chỉ gửi tới endpoint reply tạm thời `aster.reply.<32hex>` (`TemporaryEndpoints == true`). Timeout không hủy hay rollback công việc bên consumer.
- **`InMemoryTransport`:** Không bền vững — mất toàn bộ queue, redelivery timer và dữ liệu đang xử lý khi tắt app. `DisposeAsync` chờ tối đa `30s` cho handler bỏ qua cancellation.
- **RabbitMQ:**
  - `basic.cancel` khi shutdown chờ tối đa `2s` trước khi đóng channel nền.
  - Quorum queue mặc định `delivery-limit = 20`. Cấm đặt tên endpoint trùng `<x>.dead-letter` khi `<x>` đã đăng ký.
  - `IDeadLetterAdmin.Inspect` dùng cơ chế xoay vòng (`basic.get` + republish về cuối DLQ + ack) nên làm thay đổi thứ tự DLQ và có thể trùng nếu mất ack giữa chừng; property copy giới hạn theo allow-list (`MessageId`, `CorrelationId`, `ContentType`, `Type`, `DeliveryMode`, `Timestamp`, headers).
  - Queue retry TTL không có jitter phía broker.
- **Kafka:**
  - Không hỗ trợ `DelayedRedelivery` (`false`), không hỗ trợ `TemporaryEndpoints` / Request-Reply (`false`), không hỗ trợ `PrefetchCount` (`false`).
  - `DeliveryCount` quay về `1` sau rebalance hoặc khởi động lại process.
  - Khi produce vào `<endpoint>.dead-letter` gặp lỗi kích thước/bản ghi hỏng (`MsgSizeTooLarge`, `RecordListTooLarge`, `InvalidRecord`, `InvalidMsg`), Kafka phát bản DLQ rút gọn bỏ body (`aster-dlq-body-dropped=true`, header cắt còn 256 ký tự) và `Requeue` sẽ bỏ qua các bản rút gọn này.
  - `auto.offset.reset` cố định ở `earliest` cho consumer group mới.
- **Persistence & Saga:**
  - `OutboxDispatcher` kiểm tra `PublisherConfirms == true` trên **mọi** transport trong topology (fail-closed).
  - Migration chỉ hỗ trợ schema `"messaging"`. Trên EF Core 8 (`net8.0`), `MigrateAsync` chưa tự tuần tự hóa giữa nhiều replica — phải chạy từ 1 process đơn lẻ.
  - `RuntimeConfigurationInspector` dùng reflection kiểm tra execution strategy retry (Warning `3005`), có thể fail-open nếu publish với `TrimMode=full`.
  - Lưu ý: `AddAsterSagaStore<TDbContext>`, `ConfigureAsterSagaEntities` và migration `20261130224344_AddSagaStates` đã được hỗ trợ đầy đủ từ bản `1.0.0-rc.1` trở đi (cùng với Dapper và MongoDB saga stores).
  - `NotBefore` phụ thuộc đồng bộ đồng hồ giữa node ứng dụng (`TimeProvider`) và SQL Server.
- **Source Generators & Mapping:**
  - Yêu cầu tối thiểu Roslyn `4.14` (`.NET SDK 9.0.300+` / VS `17.14+`).
  - Khi destination có member `required` chỉ được thỏa bằng constructor thiếu `[SetsRequiredMembers]`, `Aster.Mapping.SourceGenerator` v1 không phát diagnostic riêng mà trình biên dịch C# báo trực tiếp `CS9035`.
  - So sánh tên member chỉ gập chữ cái ASCII (`A–Z`/`a–z`); enum alias lấy theo thứ tự khai báo metadata đầu tiên.
- **Observability:** Không có chế độ opt-in log payload message ở v1 để đảm bảo an toàn PII/secret.

---

## 3. Gợi ý cấu hình cho hệ thống tải cao (dựa trên option có thật)

1. **Mediator (`Aster.Mediator`):**
   - Dùng `Aster.Mediator.SourceGenerator` với `options.UseGeneratedRegistrations = true` (mặc định) để loại bỏ reflection scan lúc startup.
   - Nếu toàn bộ handler và pipeline behavior của bạn **stateless** (không dùng dịch vụ `Scoped` như `DbContext`), đặt `options.HandlerLifetime = ServiceLifetime.Singleton;` để giảm cấp phát instance cho mỗi lần `Send` (xem bảng baseline `Send_TwoBehaviors_Singleton`: `328 B` so với `400 B` ở `Transient`).
   - Đặt `options.NotificationPublishStrategy = NotificationPublishStrategy.Parallel` khi một notification có nhiều handler chạy I/O độc lập nhau.
2. **Mapping (`Aster.Mapping`):**
   - Với các DTO nóng (hot path) cấu trúc phẳng, dùng `[GenerateMappings]` từ `Aster.Mapping.SourceGenerator` và gọi trực tiếp hàm `static partial` (`CatalogMappings.ToDto(src)` đạt `8.858 ns` trong flat benchmark) hoặc đăng ký qua `RegisterAsterMappings(cfg)` để dùng chung qua `IMapper`.
   - Giữ mặc định inline nested map (bật mặc định ở `MappingConfiguration`) và giữ `MaxDepth` vừa đủ độ sâu thực tế (mặc định `64`, giới hạn `1..1024`).
3. **RabbitMQ (`Aster.Messaging.Transport.RabbitMQ`):**
   - Tăng `ep.PrefetchCount` (trong `1..65535`) và `ep.ConcurrentMessageLimit` (trong `1..65535`) trên `ConfigureEndpoint<TConsumer>` phù hợp với số luồng I/O/DB của worker thay vì xử lý từng 1 message.
   - Tinh chỉnh `t.PublisherChannelCount` (`1..128`, mặc định `Math.Clamp(Environment.ProcessorCount, 1, 16)`) và `t.MaxInFlightPublishesPerChannel` (`1..4096`, mặc định `128`) khi nhiều luồng publisher (>16 caller đồng thời / multi-hop) hoặc `OutboxDispatcher` đẩy đồng thời.
4. **Kafka (`Aster.Messaging.Transport.Kafka`):**
   - Luôn gán `PartitionKey` có độ phân tán tốt trên `PublishOptions` / `SendOptions` / `OutboxPublishOptions` để thông điệp trải đều nhiều partition mà vẫn giữ thứ tự theo từng thực thể/khóa.
   - Đặt `t.DefaultPartitionCount` (1..1000, mặc định `3`) phù hợp với số consumer replica và tăng `ep.ConcurrentMessageLimit` (1..1024) để xử lý song song nhiều partition trong một worker (mỗi partition vẫn xử lý tuần tự).
   - Tinh chỉnh `t.CommitInterval` (`100 ms .. 60 s`, mặc định `5 s`) và dùng `t.ClientProperties["queued.max.messages.kbytes"]` để điều chỉnh bộ đệm fetch cục bộ của librdkafka.
5. **Outbox & SQL Server (`Aster.Messaging.Persistence.EFCore` / `SqlServer`):**
   - Điều chỉnh `OutboxDispatcherOptions.BatchSize` (mặc định `50`) và `PollInterval` (mặc định `1 s`) cân đối giữa độ trễ phát và tải poll SQL; đảm bảo `LeaseDuration > 2 * PublishTimeout` (mặc định `30s` vs `10s`) và giữ `StatisticsInterval` (mặc định `30s`) để health check/metric đọc snapshot cache không quét DB.
   - **Bắt buộc bật dọn dẹp nền cho hệ thống chạy dài ngày:** cấu hình `AddAsterMessagingCleanup` với `Enabled = true`, chỉnh `BatchSize` (`1..5000`, mặc định `500`), `MaxBatchesPerRun` (`1..1000`, mặc định `20`) và `PublishedOutboxRetention` / `ProcessedInboxRetention` (hợp lý với `ReplayHorizon`) để bảng `OutboxMessages`, `OutboxDeliveries` và `InboxMessages` không phình to làm chậm index claim.
