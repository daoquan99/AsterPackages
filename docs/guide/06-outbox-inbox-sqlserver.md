# 06 — Transactional Outbox, Inbox & SQL Server

Bộ package `Aster.Messaging.Persistence.EFCore`, `Aster.Messaging.Persistence.SqlServer` và `Aster.Messaging.Persistence` (cùng `Aster.Messaging.Persistence.Abstractions`) cung cấp Outbox ghi cùng transaction với dữ liệu nghiệp vụ, `OutboxDispatcher` nền (provider-neutral, không phụ thuộc EF Core), hẹn giờ `NotBefore`, Inbox chống xử lý trùng lặp, `IOutboxAdmin` và dịch vụ dọn dẹp nền `MessagingCleanupService`.

---

## 1. Cài đặt package

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.4" /> <!-- Worker chạy AddAsterOutboxDispatcher -->
  <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence.SqlServer" Version="1.0.0-rc.4" />
  <PackageReference Include="Microsoft.EntityFrameworkCore.SqlServer" Version="10.0.15" />
</ItemGroup>
```

*(Chọn phiên bản `Microsoft.EntityFrameworkCore.SqlServer` tương ứng TFM: `8.0.34` cho `net8.0`, `10.0.15` cho `net10.0`, `11.0.0` cho `net11.0`. Nếu API Host chỉ enqueue outbox mà không chạy `OutboxDispatcher`, chỉ cần `EFCore` + `SqlServer`; Worker Service chạy `AddAsterOutboxDispatcher` nên khai báo tường minh `Aster.Messaging.Persistence`.)*

---

## 2. Kiến trúc Schema `messaging` dùng chung và Migrations

Trong mô hình Modular Monolith của ASTER, nhiều `DbContext` nghiệp vụ (ví dụ `OrdersDbContext`, `InventoryDbContext`) dùng chung **một SQL Server database** và **một schema `messaging`** chứa 4 bảng:

- `[messaging].[OutboxMessages]`
- `[messaging].[OutboxDeliveries]`
- `[messaging].[InboxMessages]`
- `[messaging].[SagaStates]`

Các **migration chính thức** nằm trong assembly `Aster.Messaging.Persistence.SqlServer` (quản lý qua `AsterMessagingSchemaDbContext`):

1. `20261129141730_InitialMessagingSchema` — tạo schema `messaging` và các bảng `InboxMessages`, `OutboxMessages`, `OutboxDeliveries`.
2. `20261129172835_AddOutboxMessagesCreatedAtIndex` — thêm index `IX_OutboxMessages_CreatedAtUtc`.
3. `20261130224344_AddSagaStates` — tạo bảng `SagaStates` (`PK_SagaStates`, cột `Version rowversion`, index lọc `IX_SagaStates_Completed`).
4. `20261203051335_AddOutboxDeliverySequence` — thêm cột `Sequence bigint IDENTITY(1,1)` vào `OutboxDeliveries` và tạo lại index `IX_OutboxDeliveries_Claim (NextAttemptAtUtc, CreatedAtUtc, Sequence) INCLUDE (TransportName)` để phá thế hòa FIFO tất định.

Do đó, trong `OnModelCreating` của từng module `DbContext`, bạn map các entity dùng chung với `excludeFromMigrations: true` (giá trị mặc định) để migration của module không tự tạo/xóa trùng bảng của schema `messaging`:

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

        // excludeFromMigrations mặc định là true; schema mặc định là "messaging"
        modelBuilder.ConfigureAsterOutboxEntities();
        modelBuilder.ConfigureAsterInboxEntities();
        // Nếu DbContext này lưu thêm Saga state thì gọi thêm:
        // modelBuilder.ConfigureAsterSagaEntities();
    }
}
```

### Áp dụng Migration tường minh (`AsterSqlServerMessagingSchemaMigrator`)

ASTER **không** tự động chạy migration ngầm. Bạn gọi tường minh `AsterSqlServerMessagingSchemaMigrator.MigrateAsync(...)` trong bước deploy/migration hoặc khi khởi động từ một tiến trình duy nhất:

```csharp
await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(app.Services, cancellationToken);
```

> **Lưu ý EF Core 8:** Trên `net8.0` (EF Core 8), `MigrateAsync()` chưa có khóa tuần tự giữa nhiều replica cùng khởi động. Hãy chạy migration từ **một** job/tiến trình duy nhất trước khi scale nhiều instance ứng dụng.
> *(Tham khảo thêm project design-time [`eng/Aster.Messaging.Migrations.Design`](../../eng/Aster.Messaging.Migrations.Design/AsterMessagingSchemaDbContextFactory.cs) nếu bạn cần xem cách `dotnet ef` tạo migration cho `AsterMessagingSchemaDbContext`.)*

---

## 3. Enqueue Outbox nguyên tử & Lên lịch `NotBefore`

Inject `IOutboxPublisher<TDbContext>` vào handler/service có cùng `TDbContext`:

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;

public sealed class PlaceOrderService(
    OrdersDbContext db,
    IOutboxPublisher<OrdersDbContext> outbox,
    TimeProvider timeProvider)
{
    public async Task<Guid> PlaceOrderAsync(string sku, int quantity, CancellationToken ct)
    {
        var order = new Order { Id = Guid.CreateVersion7(), Sku = sku, Quantity = quantity };
        db.Orders.Add(order);

        // 1. Ghi sự kiện ngay (NextAttemptAtUtc dùng SYSUTCDATETIME())
        await outbox.EnqueueAsync(
            db,
            new OrderCreated(order.Id, sku, quantity),
            cancellationToken: ct);

        // 2. Hoặc lên lịch gửi nhắc nhở sau 2 giờ (tối đa <= 365 ngày) tới 1 endpoint cụ thể
        await outbox.EnqueueAsync(
            db,
            new OrderReminder(order.Id),
            new OutboxPublishOptions
            {
                SendTo = "orders.reminders",
                NotBefore = timeProvider.GetUtcNow().AddHours(2),
            },
            ct);

        // Commit cả dữ liệu nghiệp vụ + OutboxMessages + OutboxDeliveries trong 1 SQL transaction
        await db.SaveChangesAsync(ct);
        return order.Id;
    }
}
```

- `EnqueueAsync` **không** tự gọi `SaveChangesAsync()`. Mọi thay đổi chỉ thực sự ghi xuống DB khi bạn gọi `db.SaveChangesAsync(ct)`.
- Để ghi theo lô nhiều message trong cùng transaction, inject `IOutboxBatchPublisher<TDbContext>` (được đăng ký cùng lifetime `Scoped` và cùng instance với `IOutboxPublisher<TDbContext>`) và gọi `EnqueueBatchAsync` (`1..1000` message; kiểm tra toàn phần trước khi stage nên lỗi validate ở 1 item sẽ không stage item nào; thứ tự chỉ được bảo đảm trong một lần claim trên các store có tie-breaker theo thứ tự chèn).
- Outbox chỉ hỗ trợ serializer có content type JSON (`application/json` hoặc `application/*+json`).

---

## 4. Đăng ký DI hoàn chỉnh: Minimal API & Worker Service

Trong thực tế production, bạn có thể tách **API Host** (chỉ nhận HTTP request, ghi DB + `EnqueueAsync`) và **Worker Service** (chạy `OutboxDispatcher`, consumer với `AddAsterInbox`, và `MessagingCleanupService`), hoặc chạy cả hai trong cùng process như `samples/ModularMonolith.Sample`.

### Cấu hình mẫu trong `appsettings.json` (không chứa secret thật)

```json
{
  "ConnectionStrings": {
    "Sql": "Server=localhost,1433;Database=AsterApp;User Id=sa;Password=REPLACE_WITH_SQL_PASSWORD;TrustServerCertificate=True;"
  },
  "RabbitMQ": {
    "Uri": "amqp://REPLACE_USER:REPLACE_PASSWORD@localhost:5672/"
  },
  "Outbox": {
    "BatchSize": 50,
    "PollIntervalMs": 500,
    "LeaseDurationSeconds": 30,
    "PublishTimeoutSeconds": 10,
    "MaxAttempts": 10,
    "CleanupEnabled": true,
    "PublishedRetentionDays": 7,
    "ProcessedInboxRetentionDays": 7
  }
}
```

Đặt chuỗi kết nối thật bằng User Secrets hoặc biến môi trường `ConnectionStrings__Sql` và `RabbitMQ__Uri`.

### Mẫu A: ASP.NET Core Minimal API (API Host chỉ Enqueue Outbox)

Nếu API Host chỉ enqueue vào outbox (Worker riêng chạy `OutboxDispatcher` và consumer):

```csharp
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);

var sqlConn = builder.Configuration.GetConnectionString("Sql")
    ?? throw new InvalidOperationException("Missing ConnectionStrings:Sql.");
var rabbitUri = builder.Configuration["RabbitMQ:Uri"]
    ?? throw new InvalidOperationException("Missing RabbitMQ:Uri.");

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(sqlConn));

// Đăng ký schema context, SQL store (cần cho validate & IOutboxAdmin), và typed OutboxPublisher
builder.Services.AddAsterSqlServerMessagingSchema(sqlConn);
builder.Services.AddAsterSqlServerOutboxStore(sqlConn);
builder.Services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbitmq");

// Vẫn cần đăng ký AddAsterMessaging để cung cấp topology & contract registry cho OutboxPublisher
builder.Services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<RabbitMqTransport>("rabbitmq", t => t.ConnectionString(rabbitUri));
    messaging.UseDefaultTransport("rabbitmq");
    messaging.AddMessageContract<OrderCreated>();
});

var app = builder.Build();

app.MapPost("/orders", async (
    CreateOrderRequest req,
    OrdersDbContext db,
    IOutboxPublisher<OrdersDbContext> outbox,
    CancellationToken ct) =>
{
    var order = new Order { Id = Guid.CreateVersion7(), Sku = req.Sku, Quantity = req.Quantity };
    db.Orders.Add(order);
    await outbox.EnqueueAsync(db, new OrderCreated(order.Id, req.Sku, req.Quantity), cancellationToken: ct);
    await db.SaveChangesAsync(ct);
    return Results.Created($"/orders/{order.Id}", new { order.Id });
});

app.Run();
```

### Mẫu B: Worker Service (Chạy `OutboxDispatcher`, Transactional `Inbox`, và `MessagingCleanupService`)

```csharp
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

var sqlConn = builder.Configuration.GetConnectionString("Sql")
    ?? throw new InvalidOperationException("Missing ConnectionStrings:Sql.");
var rabbitUri = builder.Configuration["RabbitMQ:Uri"]
    ?? throw new InvalidOperationException("Missing RabbitMQ:Uri.");
var outboxSection = builder.Configuration.GetSection("Outbox");

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(sqlConn));

builder.Services.AddAsterSqlServerMessagingSchema(sqlConn);
builder.Services.AddAsterSqlServerOutboxStore(sqlConn);

builder.Services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<RabbitMqTransport>("rabbitmq", t =>
    {
        t.ConnectionString(rabbitUri);
        t.PublisherConfirms = true; // BẮT BUỘC true khi chạy OutboxDispatcher
    });
    messaging.UseDefaultTransport("rabbitmq");
    messaging.AddMessageContract<OrderCreated>();
    messaging.AddConsumer<InventoryOrderCreatedConsumer>();
    messaging.ConfigureEndpoint<InventoryOrderCreatedConsumer>(ep =>
    {
        ep.Name = "inventory.order-created";
        ep.Transport = "rabbitmq";
    });
});

// Transactional Inbox chạy ở Innermost middleware: cùng SQL transaction với consumer
builder.Services.AddAsterInbox<InventoryDbContext>(options =>
{
    options.Consumers.Add(typeof(InventoryOrderCreatedConsumer));
});

// Outbox Dispatcher nền (extension từ Aster.Messaging.Persistence; OutboxDispatcherOptions giữ namespace Aster.Messaging.Persistence.EntityFrameworkCore)
builder.Services.AddAsterOutboxDispatcher(options =>
{
    options.BatchSize = outboxSection.GetValue("BatchSize", 50);
    options.PollInterval = TimeSpan.FromMilliseconds(outboxSection.GetValue("PollIntervalMs", 500));
    options.LeaseDuration = TimeSpan.FromSeconds(outboxSection.GetValue("LeaseDurationSeconds", 30));
    options.PublishTimeout = TimeSpan.FromSeconds(outboxSection.GetValue("PublishTimeoutSeconds", 10));
    options.MaxAttempts = outboxSection.GetValue("MaxAttempts", 10);
    options.StatisticsInterval = TimeSpan.FromSeconds(30); // TimeSpan.Zero để tắt refresh stats
});

// Background Cleanup (mặc định Enabled = false; bật tường minh khi cần dọn bảng)
builder.Services.AddAsterMessagingCleanup(options =>
{
    options.Enabled = outboxSection.GetValue("CleanupEnabled", true);
    options.Interval = TimeSpan.FromMinutes(5);
    options.PublishedOutboxRetention = TimeSpan.FromDays(outboxSection.GetValue("PublishedRetentionDays", 7));
    options.ProcessedInboxRetention = TimeSpan.FromDays(outboxSection.GetValue("ProcessedInboxRetentionDays", 7));
    options.ReplayHorizon = TimeSpan.FromDays(3);
    options.CompletedSagaRetention = null; // Đặt TimeSpan (vd 30 ngày) nếu muốn xóa SagaStates đã Completed
    options.BatchSize = 500;
    options.MaxBatchesPerRun = 20;
});

using var host = builder.Build();

// Chạy migration 1 lần (hoặc tách ra init container riêng trước khi start worker)
await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(host.Services);

await host.RunAsync();
```

---

## 5. Vận hành với `IOutboxAdmin`

`AddAsterSqlServerOutboxStore` tự động đăng ký `IOutboxAdmin`:

- `GetStatistics(ct)` → `OutboxStatistics(Pending, Leased, DeadLettered, OldestPendingAge)` (truy vấn index-seek nhanh, không table scan).
- `GetDeadLettered(maxCount, ct)` → lấy tối đa `1..1000` delivery đang `DeadLettered` (không bao gồm payload hay secret).
- `Replay(deliveryIds, ct)` → reset các delivery `DeadLettered` (`Status = 3`) về `Pending` (`Status = 0`, `AttemptCount = 0`).
- `CancelScheduled(messageId, ct)` → xóa atomically một message hẹn giờ nếu **mọi** delivery của nó vẫn ở trạng thái `Pending` (`Status = 0`).

Xem thêm ví dụ CLI thực tế trong [`samples/ModularMonolith.Sample/SampleApp.cs`](../../samples/ModularMonolith.Sample/SampleApp.cs) với `--outbox-dead-letters` và `--outbox-replay <id>`.

---

## 6. Lỗi thường gặp và cảnh báo lúc startup

| Thông báo lỗi / Cảnh báo | Nguyên nhân | Cách khắc phục |
|---|---|---|
| `MessagingConfigurationException: Outbox dispatcher cannot dispatch to transport '...' because PublisherConfirms is disabled.` | Một transport bất kỳ trong topology có `PublisherConfirms == false` (fail-closed trên toàn bộ topology). | Bật `t.PublisherConfirms = true` cho tất cả transport đã đăng ký. |
| `MessagingConfigurationException: OutboxDispatcherOptions.PublishTimeout * 2 (...) must be strictly less than LeaseDuration (...).` | `LeaseDuration` nhỏ hơn hoặc bằng `2 × PublishTimeout`, khiến lease có thể hết hạn trước khi kịp đánh dấu published. | Tăng `LeaseDuration` (mặc định `30s`) hoặc giảm `PublishTimeout` (mặc định `10s`) sao cho `LeaseDuration > 2 * PublishTimeout`. |
| `MessagingConfigurationException: Outbox DbContext '...' targets a different SQL Server DataSource or InitialCatalog...` | `SqlServerStoreSchemaValidator` phát hiện module `DbContext` và `AddAsterSqlServerOutboxStore` trỏ khác server/database (đã bình thường hóa alias cục bộ và probe `SERVERPROPERTY('ServerName')` / `DB_NAME()`). | Đảm bảo tất cả outbox `DbContext` và `AddAsterSqlServerOutboxStore` dùng cùng một SQL Server instance và database. |
| `MessagingConfigurationException: DbContext '...' has inbox consumers configured, but InboxMessage is not mapped.` | Gọi `AddAsterInbox<TDbContext>` nhưng quên `modelBuilder.ConfigureAsterInboxEntities()` trong `OnModelCreating`. | Gọi `ConfigureAsterInboxEntities()` (và `ConfigureAsterOutboxEntities()` nếu dùng outbox) trong `OnModelCreating`. |
| `MessagingConfigurationException: Consumer '...' is registered in multiple AddAsterInbox calls` | Một consumer type xuất hiện trong 2 lệnh `AddAsterInbox<T>` khác nhau. | Mỗi consumer chỉ gắn với đúng một module `DbContext`. |
| **Warning `EventId 3005`:** `Inbox DbContext '...' uses a retrying EF Core execution strategy while consumer '...' ... has MaxAttempts > 1` | Bật `EnableRetryOnFailure` của EF Core đồng thời bật `MaxAttempts > 1` của ASTER Messaging ⇒ tổng số lần thử nhân lên (`MaxAttempts × (1 + provider retries)`). Ngoài ra lưu ý `InboxConsumeMiddleware` gọi `ChangeTracker.Clear()` đầu mỗi lần thử lại. | Tắt retry một phía (giữ ASTER `MaxAttempts = 1` hoặc tắt `EnableRetryOnFailure` trên DbContext đó) và không giữ entity tracked qua outer middleware. |
| **Warning `EventId 3201`:** `ProcessedInboxRetention (...) is shorter than the effective redelivery and replay horizon (...)` | Thời gian giữ `InboxMessages` ngắn hơn `max(2 × tổng_redelivery_dài_nhất, ReplayHorizon)` nên message replay/redelivery có thể lọt qua bước chống trùng. | Tăng `ProcessedInboxRetention` tối thiểu gấp đôi tổng thời gian redelivery hoặc lớn hơn `ReplayHorizon`. |
| `NotSupportedException: ASTER Messaging v1 schema migrations only support the 'messaging' schema` | Truyền schema khác `"messaging"` vào `AddAsterSqlServerMessagingSchema`. | Giữ nguyên schema mặc định `"messaging"` ở v1. |

## 7. Nâng cấp bảng lớn có sẵn dữ liệu (`AddOutboxDeliverySequence`)

Migration `AddOutboxDeliverySequence` thêm cột `Sequence bigint IDENTITY(1,1) NOT NULL` vào `[messaging].[OutboxDeliveries]` và tạo lại index lọc `IX_OutboxDeliveries_Claim` với khóa `(NextAttemptAtUtc, CreatedAtUtc, Sequence) INCLUDE (TransportName)` để đảm bảo thứ tự FIFO tất định khi nhiều bản ghi trùng `NextAttemptAtUtc` và `CreatedAtUtc`:

- **Tác động khóa trên bảng lớn:** `ALTER TABLE ... ADD Sequence bigint NOT NULL IDENTITY(1,1)` điền giá trị cho toàn bộ dòng hiện có dưới khóa `Sch-M`, đồng thời xóa/tạo lại `IX_OutboxDeliveries_Claim`.
- **Khuyến nghị vận hành khi bảng `OutboxDeliveries` có hàng triệu dòng:**
  1. Dọn dẹp trước các bản ghi `Published` (`Status = 2`) cũ trước giờ bảo trì để thu gọn kích thước bảng.
  2. Xuất script SQL qua `dotnet ef migrations script` hoặc kiểm thử trên bản sao production để ước lượng thời gian khóa thực tế.
  3. Chạy migration trong cửa sổ bảo trì hoặc tạm dừng ghi/claim outbox ngắn hạn trong lúc `DROP INDEX` / `ADD Sequence` / `CREATE INDEX` thực thi.
  4. Không tự chèn cột `Sequence` bằng tay: cột `IDENTITY` do SQL Server tự cấp; các lệnh `INSERT` / `SqlBulkCopy` có danh sách cột tường minh không cần truyền `Sequence`.
