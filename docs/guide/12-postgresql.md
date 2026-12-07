# 12 — Transactional Outbox, Inbox & Saga với PostgreSQL

Package `Aster.Messaging.Persistence.PostgreSql` (kết hợp cùng `Aster.Messaging.Persistence.EFCore` và `Aster.Messaging.Persistence`) cung cấp Outbox, Inbox chống xử lý trùng lặp, lưu trữ Saga và trình dọn dẹp nền chạy trên PostgreSQL với cơ chế **at-least-once delivery** (không hỗ trợ *exactly-once* ở tầng broker).

---

## 1. Cài đặt package

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.4" /> <!-- Worker chạy AddAsterOutboxDispatcher -->
  <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence.PostgreSql" Version="1.0.0-rc.4" />
  <PackageReference Include="Npgsql.EntityFrameworkCore.PostgreSQL" Version="10.0.4" />
</ItemGroup>
```

*(Chọn phiên bản `Npgsql.EntityFrameworkCore.PostgreSQL` theo TFM: `8.0.11` cho `net8.0`, `10.0.4` cho `net10.0`, `11.0.0` cho `net11.0`.)*

---

## 2. Cấu hình `DbContext` với `AsterStoreDialect.PostgreSql`

Các module `DbContext` dùng chung một PostgreSQL database và một schema (mặc định `"messaging"`) chứa 4 bảng: `OutboxMessages`, `OutboxDeliveries`, `InboxMessages` và `SagaStates`.

Trong `OnModelCreating`, gọi các overload nhận `AsterStoreDialect.PostgreSql` với `excludeFromMigrations: true` (mặc định):

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(entity =>
        {
            entity.ToTable("Orders", "orders");
            entity.HasKey(e => e.Id);
        });

        modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql);
        modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql);
        // Nếu module lưu Saga state trong cùng DbContext:
        // modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql);
    }
}
```

### Ánh xạ kiểu dữ liệu & Optimistic Concurrency trên Saga

- `Guid` → `uuid`, `string(n)` → `varchar(n)`, chuỗi dài (`Payload`, `Headers`, `Data`) → `text`.
- `OutboxDelivery.Status` → `smallint` (có value converter EF Core), `AttemptCount`/`SchemaVersion` → `integer`, thời gian UTC → `timestamptz` (giá trị mặc định SQL `now()`).
- Filtered indexes: `IX_OutboxDeliveries_Claim` với `"Status" < 2`, `IX_SagaStates_Completed` với `"CompletedAtUtc" IS NOT NULL`.
- `SagaStates.Version` ánh xạ sang cột `bytea` (`IsConcurrencyToken().ValueGeneratedNever()`). Vì PostgreSQL không có kiểu `rowversion` tự tăng như SQL Server, `EfCoreSagaStore` tự động xoay vòng một token 16 byte mới mỗi lần `Insert`/`Update` trong khi giữ `OriginalValue` để EF kiểm tra xung đột đồng thời.
- Schema và identifier PostgreSQL bị giới hạn tối đa **63 UTF-8 bytes** (`\A[A-Za-z_][A-Za-z0-9_]{0,62}\z`); vượt ngưỡng sẽ ném `ArgumentException`.

---

## 3. Áp dụng Migration (`AsterPostgreSqlMessagingSchemaMigrator`)

ASTER **không** tự chạy migration khi khởi động. Hãy đăng ký `AddAsterPostgreSqlMessagingSchema` và chạy `AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync` từ một tác vụ deploy hoặc điểm khởi tạo đơn:

```csharp
using Aster.Messaging.Persistence.PostgreSql;

// Trong tool/step deploy migration:
services.AddAsterPostgreSqlMessagingSchema(postgresConnectionString);
await using var sp = services.BuildServiceProvider();
await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(sp, cancellationToken);
```

- Lịch sử migration được lưu trong bảng `"__EFMigrationsHistory"` thuộc cùng schema (`"messaging"`).
- Migration khởi tạo `InitialPostgreSqlMessagingSchema` nằm trong assembly `Aster.Messaging.Persistence.PostgreSql`.

---

## 4. Đăng ký DI cho Host / Worker

Luôn đặt `Include Error Detail=false` trong connection string truyền cho Npgsql `DbContext`:

```csharp
var pgConn = "Host=db.internal;Port=5432;Database=orders;Username=app;Password=...;Include Error Detail=false;Max Pool Size=64";

services.AddDbContext<OrdersDbContext>(o => o.UseNpgsql(pgConn));

services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t => { /* ... */ });
});

services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
services.AddAsterInbox<OrdersDbContext>(o => o.Consumers.Add(typeof(OrderCreatedConsumer)));
services.AddAsterSagaStore<OrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

services.AddAsterPostgreSqlOutboxStore(pgConn);
services.AddAsterOutboxDispatcher(o =>
{
    o.BatchSize = 100;
    o.MaxPublishConcurrency = 16;
});
```

- **Connection pool (`Max Pool Size`):** Đặt `Max Pool Size >= MaxPublishConcurrency + 4` (tính thêm các kết nối từ `Inbox`, `Saga` và cleanup) để tránh nghẽn pool khi chạy dispatcher song song.
- `AddAsterPostgreSqlOutboxStore` tự động chuẩn hóa store connection string với `Include Error Detail=false` và `Enlist=false` (không ghi log connection string, host hay mật khẩu), đồng thời đăng ký `IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, `IDbUniqueViolationClassifier` và validator khởi động.
- `OutboxStore.Claim` khóa chọn dòng hợp lệ bằng `FOR UPDATE OF d SKIP LOCKED` trong một round-trip duy nhất và cấp `LeaseToken` (`gen_random_uuid()`) riêng cho từng delivery.
- `IOutboxBatchStore.MarkPublishedBatch` cập nhật theo chunk tối đa 500 dòng qua `unnest(@ids, @tokens)`.
- `CancelScheduled` chạy trong transaction khóa `OutboxMessages` và các `OutboxDeliveries` con bằng `FOR UPDATE` để đảm bảo chỉ xóa khi tất cả delivery còn trạng thái `Pending`.

---

## 5. Xử lý lỗi & EventId chẩn đoán (3501–3504)

| EventId | Mức | Ý nghĩa & Cách khắc phục |
|---|---|---|
| **3501** | `Error` | Schema chưa áp dụng migration cuối của `AsterPostgreSqlMessagingSchemaDbContext` (`MessagingConfigurationException`). Chạy `AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync`. |
| **3502** | `Error` | Provider hoặc DB target giữa module `DbContext` (`IOutboxPublisher<T>`) và outbox store không khớp, hoặc probe thất bại sau timeout 10 giây (fail-closed). Kiểm tra lại connection string. |
| **3503** | `Warning` | Giao dịch PostgreSQL gặp xung đột `40P01` (deadlock) hoặc `40001` (serialization failure) và đang retry (tối đa 3 lần với backoff 50/100/200 ms ± 50% jitter trước khi ném `MessagingException`). |
| **3504** | `Warning` | `Include Error Detail` trên store input hoặc Npgsql `DbContext` chưa được đặt tường minh về `false`. Thêm `Include Error Detail=false` vào connection string để tránh rò rỉ dữ liệu chi tiết. |

**Lỗi cấu hình thường gặp khác:**
- Thiếu `AsterStoreDialect.PostgreSql` trên bất kỳ `DbContext` nào map entity `Outbox`/`Inbox`/`Saga`: host sẽ từ chối khởi động với `MessagingConfigurationException` yêu cầu gọi `ConfigureAster*Entities(AsterStoreDialect.PostgreSql)`.
- Truyền tên schema vượt quá 63 byte UTF-8 hoặc sai định dạng định danh: ném `ArgumentException` ngay lúc cấu hình.

## 6. Nâng cấp bảng lớn có sẵn dữ liệu (`AddOutboxDeliverySequence`)

Migration `AddOutboxDeliverySequence` thêm cột `"Sequence" bigint GENERATED ALWAYS AS IDENTITY NOT NULL` vào `"messaging"."OutboxDeliveries"` và tạo lại index lọc `IX_OutboxDeliveries_Claim` trên `("NextAttemptAtUtc", "CreatedAtUtc", "Sequence") WHERE "Status" < 2`:

- **Tác động khóa trên bảng lớn:** Ở PostgreSQL, `ALTER TABLE ... ADD COLUMN "Sequence" bigint GENERATED ALWAYS AS IDENTITY NOT NULL` giữ khóa `ACCESS EXCLUSIVE` trong lúc gắn identity và ghi lại/điền giá trị cho các dòng hiện có; `CREATE INDEX` mặc định giữ khóa `SHARE` (chặn ghi đồng thời).
- **Khuyến nghị vận hành khi bảng `OutboxDeliveries` lớn:**
  1. Dọn hoặc lưu trữ trước các dòng `Published` cũ trước khi chạy nâng cấp.
  2. Kiểm tra trước script DDL bằng `dotnet ef migrations script` trên môi trường staging có dung lượng tương đương.
  3. Nếu chỉ muốn tách thời gian khóa dựng index sau khi thêm cột `"Sequence"`, có thể áp dụng DDL ngoài cửa sổ giao dịch (tạo index mới bằng `CREATE INDEX CONCURRENTLY`) rồi đồng bộ lịch sử migration, hoặc chạy trực tiếp trong cửa sổ bảo trì ngắn.
  4. Không truyền `"Sequence"` vào `INSERT`/`COPY` thông thường vì cột dùng `GENERATED ALWAYS AS IDENTITY`.
