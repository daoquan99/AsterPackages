# 18 — Transactional Outbox, Inbox & Saga với Dapper (SQL Server & PostgreSQL)

Bộ 3 package **`Aster.Messaging.Persistence.Dapper`**, **`Aster.Messaging.Persistence.Dapper.SqlServer`** và **`Aster.Messaging.Persistence.Dapper.PostgreSql`** (kết hợp cùng `Aster.Messaging.Persistence`) cung cấp Outbox giao dịch nguyên tử, batch enqueue/claim, Inbox chống trùng lặp, Saga store và dọn dẹp theo retention bằng Dapper/ADO.NET thuần — **không phụ thuộc EF Core** và **không dùng Dapper Plus**. Ngữ nghĩa giao nhận vẫn là **at-least-once**; ASTER **không** hỗ trợ *exactly-once*.

---

## 1. Cài đặt package

Chỉ cài package provider đúng hệ cơ sở dữ liệu bạn dùng:

```xml
<!-- SQL Server (không kéo EF Core hay Npgsql) -->
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence.Dapper.SqlServer" Version="1.0.0-rc.5" />
</ItemGroup>

<!-- PostgreSQL (không kéo EF Core hay Microsoft.Data.SqlClient) -->
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence.Dapper.PostgreSql" Version="1.0.0-rc.5" />
</ItemGroup>
```

---

## 2. Schema & Tương thích hai chiều với EF Core

- Cả hai provider Dapper dùng chung cấu trúc bảng và index với EF Core (`OutboxMessages`, `OutboxDeliveries` kèm cột `Sequence`, `InboxMessages`, `SagaStates`).
- Database đã tạo bằng migration của `Aster.Messaging.Persistence.SqlServer` hoặc `Aster.Messaging.Persistence.PostgreSql` chạy thẳng với Dapper mà **không** cần bảng phiên bản phụ.
- Nếu không dùng EF Core Migrations, gọi tường minh trình khởi tạo DDL opt-in (`IDapperMessagingSchemaInitializer.EnsureSchemaAsync`) tại bước deploy — host **không** tự chạy DDL lúc startup:

```csharp
using Aster.Messaging.Persistence.Dapper;

await using var sp = services.BuildServiceProvider();
await sp.GetRequiredService<IDapperMessagingSchemaInitializer>()
    .EnsureSchemaAsync(cancellationToken);
```

---

## 3. Đăng ký DI (`AddAsterDapperSqlServer` / `AddAsterDapperPostgreSql`)

```csharp
services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t => { /* ... */ });
    m.AddConsumer<OrderCreatedConsumer>();
    m.ConfigureEndpoint<OrderCreatedConsumer>(ep =>
    {
        ep.Name = "orders-processor";
        ep.Transport = "rabbit";
    });
});

// Hoặc AddAsterDapperPostgreSql(pgConn, ...)
services.AddAsterDapperSqlServer(sqlConn, o =>
{
    o.Schema = "messaging";
    o.DefaultTransport = "rabbit";
    o.BulkInsertThreshold = 32; // >= 32 (batch đồng nhất NotBefore) dùng SqlBulkCopy / COPY BINARY
    o.CommandTimeout = TimeSpan.FromSeconds(30);
    o.ValidateSchemaOnStartup = true;
});

services.AddAsterDapperInbox(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst; // hoặc CheckFirst
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});

services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
services.AddAsterDapperMessagingCleanup(o => o.Enabled = true);
services.AddAsterOutboxDispatcher(o =>
{
    o.BatchSize = 100;
    o.MaxPublishConcurrency = 16;
});
```

- **PostgreSQL bảo mật chuỗi kết nối:** Store tự ép `Include Error Detail=false` và `Enlist=false` (ghi Warning `3704` nếu connection string đầu vào chưa đặt `Include Error Detail=false`). Có thể dùng `o.ConnectionFactory` cho Managed Identity hoặc `NpgsqlDataSource`.

---

## 4. Ghi Outbox nguyên tử & `IDapperConsumeSession`

- `IDapperOutboxPublisher.EnqueueAsync` và `IDapperOutboxBatchPublisher.EnqueueBatchAsync` (từ `1..1000` message) bắt buộc dùng chung `DbConnection` đang mở và `DbTransaction` đang hoạt động (truyền `(conn, tx)`, truyền `(tx)`, hoặc để middleware tự gắn qua `IDapperConsumeSession` trong phạm vi Inbox).
- Với batch đồng nhất `NotBefore` có từ `BulkInsertThreshold` (`32`) dòng trở lên, SQL Server dùng streaming zero-`DataTable` `SqlBulkCopy` kèm `ColumnOrderHints` (`Id` tăng dần) và ID đơn điệu theo thứ tự `SqlGuid` (`bytes[10..15]` ms, `bytes[8..9]` sub-counter 14-bit) tránh phân mảnh clustered PK; PostgreSQL dùng 2 luồng `NpgsqlBinaryImporter` (`COPY ... (FORMAT BINARY)`) với UUIDv7 đơn điệu. Dưới ngưỡng hoặc khi trộn `NotBefore`, hệ thống tự chuyển về multi-row parameterized `INSERT`.
- Trong consumer bật `AddAsterDapperInbox`:
  - `DapperInboxConsumeMiddleware` (tự dự phòng `NullLogger` nếu app không gọi `AddLogging()`) chèn bản ghi inbox trước khi gọi `next()` **tối đa 1 lần** (`OUTPUT 1 ... WHERE NOT EXISTS` + `2627`/`2601` trên SQL Server; `ON CONFLICT DO NOTHING RETURNING 1` + `23505` trên PostgreSQL).
  - Consumer inject `IDapperConsumeSession` để ghi SQL nghiệp vụ, gọi `IDapperOutboxPublisher` / `IDapperOutboxBatchPublisher`, và cập nhật `DapperSagaStore` trên cùng một transaction nguyên tử.

---

## 5. Bảng EventId chẩn đoán (`3701–3717`)

Không log payload, header, tenant ID, connection string hay chi tiết lỗi DB thô:

| EventId | Mức | Ý nghĩa |
|---|---|---|
| **3701** | `Critical` | `StartupValidationFailed` — thiếu bảng hoặc thiếu cột `OutboxDeliveries.Sequence` |
| **3702** | `Information` | `StartupValidationSucceeded` |
| **3703** | `Information` | `SchemaInitialized` |
| **3704** | `Warning` | `PostgreSqlErrorDetailForcedOff` |
| **3705** | `Information` | `InboxDuplicateSkipped` |
| **3706** | `Warning` | `TransientConflictRetried` (`1205` / `40P01` / `40001`, tối đa 3 lần với 50/100/200 ms ±50% jitter) |
| **3707** | `Error` | `TransientConflictExhausted` |
| **3708** | `Warning` | `BulkInsertFallback` |
| **3709** | `Debug` | `BulkInsertCompleted` |
| **3710** | `Information` | `CleanupStarted` |
| **3711** | `Debug` | `CleanupSweepCompleted` |
| **3712** | `Warning` | `CleanupDeferredDeadlock` |
| **3713** | `Error` | `CleanupFailed` |
| **3714** | `Information` | `CleanupDisabled` |
| **3715** | `Debug` | `StartupValidationSkipped` |
| **3716** | `Warning` | `InboxRetentionBelowHorizon` (`ProcessedInboxRetention < ReplayHorizon`) |
| **3717** | `Warning` | `SagaStoreWithoutInbox` |
