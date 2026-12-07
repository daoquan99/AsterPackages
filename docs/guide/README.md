# Hướng dẫn sử dụng ASTER

Bộ tài liệu hướng dẫn thực hành từng bước bằng tiếng Việt cho hệ sinh thái thư viện **ASTER** (`1.0.0-rc.4`, giấy phép `Apache-2.0`): từ build mã nguồn trên máy, nhúng package vào ứng dụng thật (Minimal API & Worker Service), cấu hình tải cao, đến đóng gói và phát hành lên NuGet.

> **Lưu ý về ngữ nghĩa giao nhận:** ASTER chỉ cung cấp **at-least-once** trên mọi transport. Mọi consumer, saga và `IDeadLetterObserver` phải được thiết kế theo hướng idempotent (hoặc bật Transactional Inbox).

---

## Mục lục

| # | Tài liệu | Nội dung chính |
|---|---|---|
| 01 | [Build và chạy test cục bộ](01-build-local.md) | Khôi phục, build `Release`, chạy Unit / Contract / Architecture / Integration tests, DocFX và lỗi SDK/Docker thường gặp |
| 02 | [Đưa ASTER vào project của bạn](02-dung-trong-project.md) | 3 cách tích hợp: Feed NuGet cục bộ (khuyến nghị, hỗ trợ CPM), `ProjectReference`, và tham chiếu DLL trực tiếp |
| 03 | [Mediator (`Aster.Mediator`)](03-mediator.md) | `IRequest`, `INotification`, `IPipelineBehavior`, Source Generator (`ASTER1001`–`ASTER1004`), DI lifetime và lỗi startup |
| 04 | [Object Mapping (`Aster.Mapping`)](04-mapping.md) | `CreateMap`, `ForMember`, `ReverseMap`, `ITypeConverter`, `[GenerateMappings]` (`ASTER2001`–`ASTER2010`), quy tắc và lỗi thường gặp |
| 05 | [Messaging Runtime & Transports](05-messaging.md) | Contracts `[AsterMessage]`, `InMemory`, `RabbitMQ`, `Kafka`, Retry/Redelivery/DLQ, bảo mật và validation startup |
| 06 | [Outbox, Inbox & SQL Server](06-outbox-inbox-sqlserver.md) | EF Core + SQL Server shared `messaging` schema, migration `AddSagaStates`, `IOutboxAdmin`, `NotBefore`, Cleanup service |
| 07 | [Request / Reply & Stateful Sagas](07-request-reply-saga.md) | `IRequestClient<,>`, `ConsumeContext.Respond`, `ISagaHandler<,>`, `InMemorySagaStore` & `AddAsterSagaStore<TDbContext>` |
| 08 | [Observability & Health Checks](08-observability-health.md) | OpenTelemetry tracing/metrics (`Aster.Messaging.OpenTelemetry`), readiness probes (`Aster.Messaging.HealthChecks`) |
| 09 | [Đóng gói và Publish lên NuGet](09-dong-goi-va-publish.md) | SemVer, `PublicAPI.Shipped`/`Unshipped`, `AsterReleaseBuild`, SBOM/Licenses/Smoke, push thủ công (NuGet.org & GitHub Packages) & `release.yml` |
| 10 | [Hiệu năng, Benchmark & Giới hạn](10-hieu-nang-va-gioi-han.md) | Kết quả benchmark thực tế ([`report-p11.md`](../benchmarks/report-p11.md), [`report-p10.md`](../benchmarks/report-p10.md) & [`report-p6.md`](../benchmarks/report-p6.md)), giới hạn v1 và cấu hình tối ưu cho tải cao |
| 11 | [Hướng dẫn cấu hình tải cao](11-tai-cao.md) | `PublishBatch`, Kafka producer/consumer tuning (`PartitionQueueCapacity`), Outbox `MaxPublishConcurrency`, Inbox `CheckFirst`, Mongo `ix_claim_v2`, Redis `MaxMessageBytes` và LoadHarness |
| 12 | [Outbox, Inbox & Saga với PostgreSQL](12-postgresql.md) | `Aster.Messaging.Persistence.PostgreSql`, `AsterStoreDialect.PostgreSql`, `FOR UPDATE SKIP LOCKED`, `unnest` batch mark, `bytea` saga version, EventId `3501`–`3504` |
| 13 | [Redis Streams Transport](13-redis-streams.md) | `Aster.Messaging.Transport.Redis`, `XREADGROUP`, heartbeat `XCLAIM 0 JUSTID`, `XAUTOCLAIM`, `noeviction` probe, `MaxMessageBytes` và giới hạn vận hành |
| 14 | [Outbox, Inbox & Saga với MongoDB](14-mongodb.md) | `Aster.Messaging.Persistence.MongoDb`, Replica Set/Sharded Cluster, `$$NOW` & `ix_claim_v2`, `IMongoConsumeSession`, TTL index, EventId `3601`–`3613` |
| 15 | [Serializer `Newtonsoft.Json` cho Legacy](15-newtonsoft-json.md) | `Aster.Messaging.Serialization.NewtonsoftJson`, `UseNewtonsoftJson`, `AllowListSerializationBinder`, `MaxDepth`, UTF-8 & trailing content |
| 16 | [Hướng dẫn nâng cấp `1.0.0-rc.1` → `1.0.0-rc.2`](16-nang-cap-rc1-rc2.md) | Tách `Aster.Messaging.Persistence`, Kafka `ClientProperties` deny-list & `PartitionQueueCapacity`, Mongo `ix_claim_v2`, các package mới rc.2 |
| 17 | [Hướng dẫn nâng cấp `1.0.0-rc.2` → `1.0.0-rc.3`](17-nang-cap-rc2-rc3.md) | RabbitMQ `SeparateConsumerConnection` & prefetch mặc định mới, `ChannelAckBatcher` recovery, Outbox batch enqueue, `Sequence` IDENTITY, Inbox `OUTPUT 1`/`RETURNING 1`, Mongo `3609`/`3613` |
| 18 | [Outbox, Inbox & Saga với Dapper (SQL Server & PostgreSQL)](18-dapper.md) | `Aster.Messaging.Persistence.Dapper*`, không EF Core, `IDapperConsumeSession`, `SqlBulkCopy` / `COPY BINARY`, tương thích EF Core, EventId `3701`–`3717` |
| 19 | [Hướng dẫn nâng cấp `1.0.0-rc.3` → `1.0.0-rc.4`](19-nang-cap-rc3-rc4.md) | Đổi tên API trước GA, RabbitMQ pipelining & `ConsumerPrefetchMemoryBudgetBytes`, gói Dapper, ID SQL Server `SqlGuid`, `mark_outcome_unknown` & nhả permit |

---

## Sơ đồ chọn package theo nhu cầu

```text
Bạn cần giải quyết bài toán nào?
│
├── 1. Tách Command / Query / Notification trong cùng process (In-Process)
│      └── Cài: Aster.Mediator
│          └── Muốn bỏ reflection scan lúc startup? -> Thêm: Aster.Mediator.SourceGenerator (PrivateAssets="all")
│
├── 2. Map DTO <-> Entity có validate sớm lúc startup
│      └── Cài: Aster.Mapping
│          └── Muốn sinh code compile-time? -> Thêm: Aster.Mapping.SourceGenerator (PrivateAssets="all")
│
└── 3. Truyền thông điệp bất đồng bộ giữa các module / microservice
       └── Cài: Aster.Messaging (tự kéo Abstractions & Transport.Abstractions)
           │
           ├── Chọn Transport (có thể dùng nhiều transport cùng lúc):
           │     ├── Test / dev cục bộ (mất dữ liệu khi tắt app) ──▶ Aster.Messaging.Transport.InMemory
           │     ├── Broker hàng đợi AMQP 0-9-1 (Queue, Quorum, Retry TTL, Request/Reply) ──▶ Aster.Messaging.Transport.RabbitMQ
           │     ├── Event streaming theo partition (không có Request/Reply & Delayed Redelivery) ──▶ Aster.Messaging.Transport.Kafka
           │     └── Redis Streams nhẹ trên RAM (không có Request/Reply & Delayed Redelivery) ──▶ Aster.Messaging.Transport.Redis
           │
           ├── Cần Outbox / Inbox / Saga bền vững?
           │     ├── Chạy OutboxDispatcher (provider-neutral, không EF Core) ──▶ Aster.Messaging.Persistence
           │     ├── SQL Server (EF Core) ──▶ Aster.Messaging.Persistence.EFCore + Aster.Messaging.Persistence.SqlServer
           │     ├── PostgreSQL (EF Core) ──▶ Aster.Messaging.Persistence.EFCore + Aster.Messaging.Persistence.PostgreSql
           │     ├── SQL Server (Dapper, không EF Core) ──▶ Aster.Messaging.Persistence.Dapper.SqlServer + Aster.Messaging.Persistence
           │     ├── PostgreSQL (Dapper, không EF Core) ──▶ Aster.Messaging.Persistence.Dapper.PostgreSql + Aster.Messaging.Persistence
           │     └── MongoDB (Replica Set, không EF Core) ──▶ Aster.Messaging.Persistence.MongoDb + Aster.Messaging.Persistence
           │
           ├── Tương thích JSON legacy (PascalCase, [JsonProperty], custom JsonConverter)?
           │     └── Aster.Messaging.Serialization.NewtonsoftJson
           │
           └── Cần giám sát vận hành?
                 ├── Tracing & Metrics (OpenTelemetry) ──▶ Aster.Messaging.OpenTelemetry
                 └── Readiness Health Checks (ASP.NET Core) ──▶ Aster.Messaging.HealthChecks
```

### Danh mục 23 package trong ASTER

| Package | Target Framework | Vai trò |
|---|---|---|
| `Aster.Mediator` | `net8.0;net10.0;net11.0` | In-process `ISender`, `IPublisher`, `IMediator`, pipeline behavior |
| `Aster.Mediator.SourceGenerator` | `netstandard2.0` (analyzer) | Sinh module đăng ký handler compile-time (`analyzers/dotnet/cs`, không có `lib/`) |
| `Aster.Mapping` | `net8.0;net10.0;net11.0` | Object mapping, compile expression, `MaxDepth` cycle guard |
| `Aster.Mapping.SourceGenerator` | `netstandard2.0` (analyzer) | Sinh hàm `[GenerateMappings]` `static partial` (`analyzers/dotnet/cs`, fingerprint `v2`) |
| `Aster.Messaging.Abstractions` | `net8.0;net10.0;net11.0` | Contract `[AsterMessage]`, `MessageEnvelope`, `IConsumer<T>`, `IBatchPublishEndpoint`, retry/request-reply abstractions |
| `Aster.Messaging.Transport.Abstractions` | `net8.0;net10.0;net11.0` | Giao diện transport provider (`IMessageTransport`, `ITransportBatchPublisher`, `ITransportCapabilities`, `IDeadLetterQueueAdmin`) |
| `Aster.Messaging` | `net8.0;net10.0;net11.0` | Runtime trung tâm: topology, contract allow-list, batch publish, retry/redelivery/DLQ, request/reply, sagas, telemetry |
| `Aster.Messaging.Transport.InMemory` | `net8.0;net10.0;net11.0` | Transport chạy trên RAM cho unit/integration test và dev cục bộ |
| `Aster.Messaging.Transport.RabbitMQ` | `net8.0;net10.0;net11.0` | Transport RabbitMQ (`RabbitMQ.Client` 7.3.0): confirms, batch, quorum queues, TTL retry queues, TLS 1.2+ |
| `Aster.Messaging.Transport.Kafka` | `net8.0;net10.0;net11.0` | Transport Apache Kafka (`Confluent.Kafka` 2.16.0): thứ tự theo partition, batch, `PartitionQueueCapacity`, DLQ topic, TLS/SASL |
| `Aster.Messaging.Transport.Redis` | `net8.0;net10.0;net11.0` | Transport Redis Streams (`StackExchange.Redis` 3.4.35): consumer group, `PublishBatch` pipeline, heartbeat/auto-claim, DLQ |
| `Aster.Messaging.Persistence.Abstractions` | `net8.0;net10.0;net11.0` | Interface `IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `InboxDuplicateCheck`, `IMessagingCleanupStore`, `ISagaCleanupStore` |
| `Aster.Messaging.Persistence` | `net8.0;net10.0;net11.0` | `OutboxDispatcher` provider-neutral, `OutboxDispatcherOptions`, `AddAsterOutboxDispatcher` (không phụ thuộc EF Core) |
| `Aster.Messaging.Persistence.EFCore` | `net8.0;net10.0;net11.0` | Outbox/Inbox/Saga store cho EF Core (`AsterStoreDialect`), `MessagingCleanupService` (kéo theo `Aster.Messaging.Persistence`) |
| `Aster.Messaging.Persistence.SqlServer` | `net8.0;net10.0;net11.0` | SQL Server lease claim, batch mark, deadlock 1205 retry, cleanup, EF migrations schema `messaging` |
| `Aster.Messaging.Persistence.PostgreSql` | `net8.0;net10.0;net11.0` | PostgreSQL `FOR UPDATE SKIP LOCKED`, `unnest` batch mark, `bytea` saga version, `40P01`/`40001` retry, migrations |
| `Aster.Messaging.Persistence.Dapper` | `net8.0;net10.0;net11.0` | Core Dapper persistence (`Dapper` 2.1.100, không EF Core): `IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, `DapperSagaStore`, `IDapperMessagingSchemaInitializer` |
| `Aster.Messaging.Persistence.Dapper.SqlServer` | `net8.0;net10.0;net11.0` | Provider SQL Server cho Dapper (`SqlBulkCopy`, `UPDLOCK/READPAST`, `OUTPUT 1`, `rowversion`, script DDL opt-in) |
| `Aster.Messaging.Persistence.Dapper.PostgreSql` | `net8.0;net10.0;net11.0` | Provider PostgreSQL cho Dapper (`COPY BINARY`, `FOR UPDATE SKIP LOCKED`, `unnest`, `ON CONFLICT RETURNING 1`, `bytea`, script DDL opt-in) |
| `Aster.Messaging.Persistence.MongoDb` | `net8.0;net10.0;net11.0` | MongoDB (`MongoDB.Driver` 3.14.1, không EF Core) Outbox/Inbox/Saga trên multi-document transaction, TTL index |
| `Aster.Messaging.Serialization.NewtonsoftJson` | `net8.0;net10.0;net11.0` | Serializer tùy chọn cho hệ legacy (`Newtonsoft.Json` 13.0.4), `UseNewtonsoftJson`, `AllowListSerializationBinder` |
| `Aster.Messaging.OpenTelemetry` | `net8.0;net10.0;net11.0` | Extension `AddAsterMessagingInstrumentation()` cho `TracerProviderBuilder` và `MeterProviderBuilder` |
| `Aster.Messaging.HealthChecks` | `net8.0;net10.0;net11.0` | Readiness probes `AddAsterMessaging()` và `AddAsterOutbox()` |

Cài một nhóm package sẽ **không** kéo theo các nhóm khác (ví dụ cài `Aster.Mediator` hoàn toàn không kéo RabbitMQ, Kafka hay EF Core). Ranh giới này được khóa cứng bằng `Aster.Architecture.Tests`.

---

## Yêu cầu môi trường

1. **.NET SDK:**
   - Khi build chính repo ASTER: `global.json` pin SDK **`11.0.100`** (`"rollForward": "latestFeature"`, `"allowPrerelease": false`).
   - Khi build project ứng dụng của bạn sử dụng Source Generator (`Aster.Mediator.SourceGenerator` hoặc `Aster.Mapping.SourceGenerator`): tối thiểu cần **Roslyn 4.14** (**.NET SDK 9.0.300+** hoặc Visual Studio 2022 **17.14+**).
2. **Target Framework (TFM) hỗ trợ:**
   - **`net10.0` (LTS):** Khuyến nghị làm chuẩn cho ứng dụng production.
   - **`net11.0` (STS):** Được hỗ trợ và test song song trên CI.
   - **`net8.0` (Chỉ tương thích):** Microsoft đã kết thúc hỗ trợ chuẩn cho .NET 8 từ **2026-11-10**; ASTER giữ `net8.0` để hỗ trợ lộ trình nâng cấp nhưng không backport bản vá bảo mật runtime riêng.
   - Phiên bản dependency Microsoft/EF Core được chọn tự động theo TFM (`net8.0` dùng EF Core `8.0.34`, `net10.0` dùng `10.0.15`, `net11.0` dùng `11.0.0`).
3. **Docker (tùy chọn):**
   - **Không cần Docker** để build solution, chạy Unit/Contract/Architecture tests, hoặc dùng `Aster.Mediator`, `Aster.Mapping`, `InMemoryTransport`.
   - **Cần Docker** (Docker Desktop trên Windows/macOS hoặc Docker Engine trên Linux) để chạy các bộ Integration test (`SqlServer`, `PostgreSql`, `MongoDb`, `RabbitMQ`, `Kafka`, `Redis` qua Testcontainers) hoặc chạy `samples/ModularMonolith.Sample` với RabbitMQ + SQL Server thật.
4. **PowerShell 7 (`pwsh`):**
   - Các script tự động hóa trong `eng/scripts/*.ps1` yêu cầu PowerShell 7.0 trở lên (`#requires -Version 7.0`).
