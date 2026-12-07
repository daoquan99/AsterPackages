# 07 — Broker Request / Reply & Stateful Sagas

Tài liệu này hướng dẫn hai mô hình tương tác nâng cao có sẵn trong `Aster.Messaging` và `Aster.Messaging.Persistence.EFCore` / `SqlServer`:

1. **Request / Reply qua Broker** (`IRequestClient<TRequest, TResponse>` & `ConsumeContext.Respond`).
2. **Stateful Sagas** (`ISagaHandler<TData, TMessage>` với `InMemorySagaStore` cho dev/test và `AddAsterSagaStore<TDbContext>` trên SQL Server cho production).

---

## Phần A: Broker Request / Reply

### 1. Yêu cầu package và Transport hỗ trợ

- Package: `Aster.Messaging` + một transport có `ITransportCapabilities.TemporaryEndpoints == true` (`InMemoryTransport` hoặc `RabbitMqTransport`).
- **Lưu ý:** `KafkaTransport` có `TemporaryEndpoints = false` ở v1 nên **không hỗ trợ** Request/Reply (dùng `AddRequestClient` với Kafka sẽ lỗi `UnsupportedTransportCapabilityException` lúc startup).

### 2. Contracts Request & Response

```csharp
using Aster.Messaging;

namespace Inventory.Contracts;

[AsterMessage("inventory.check-stock", 1)]
public sealed record CheckStockRequest(string Sku);

[AsterMessage("inventory.stock-status", 1)]
public sealed record StockStatusResponse(string Sku, int AvailableQuantity);
```

### 3. Minimal API (Caller dùng `IRequestClient<,>`)

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.RabbitMQ;
using Inventory.Contracts;

var builder = WebApplication.CreateBuilder(args);

var rabbitUri = builder.Configuration["RabbitMQ:Uri"]
    ?? throw new InvalidOperationException("Missing RabbitMQ:Uri.");

builder.Services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<RabbitMqTransport>("rabbitmq", t => t.ConnectionString(rabbitUri));
    messaging.UseDefaultTransport("rabbitmq");

    messaging.AddRequestClient<CheckStockRequest, StockStatusResponse>(rc =>
    {
        rc.Destination = "inventory.check-stock";
        rc.Transport = "rabbitmq"; // tùy chọn nếu chỉ có 1 transport
        rc.DefaultTimeout = TimeSpan.FromSeconds(15); // 1 giây .. 5 phút (mặc định 30s)
    });
});

var app = builder.Build();

app.MapGet("/stock/{sku}", async (
    string sku,
    IRequestClient<CheckStockRequest, StockStatusResponse> client,
    CancellationToken ct) =>
{
    try
    {
        var response = await client.GetResponse(
            new CheckStockRequest(sku),
            new RequestOptions { Timeout = TimeSpan.FromSeconds(10) },
            ct);
        return Results.Ok(response);
    }
    catch (RequestTimeoutException)
    {
        return Results.StatusCode(StatusCodes.Status504GatewayTimeout);
    }
});

app.Run();
```

### 4. Worker Service (Responder dùng `ConsumeContext.Respond`)

```csharp
using Aster.Messaging;
using Inventory.Contracts;
using Microsoft.Extensions.Hosting;

public sealed class CheckStockConsumer : IConsumer<CheckStockRequest>
{
    public async Task Consume(ConsumeContext<CheckStockRequest> context)
    {
        // Giả lập tra cứu tồn kho
        var available = 42;
        await context.Respond(
            new StockStatusResponse(context.Message.Sku, available),
            context.CancellationToken);
    }
}
```

### 5. Quy tắc quan trọng của Request / Reply

- **`RequestOptions.MessageId` bị bỏ qua:** `GetResponse` luôn tự tạo `MessageId` mới để tránh trùng khóa correlation.
- **Response được buffer tới sau khi commit:** `context.Respond(...)` kiểm tra địa chỉ reply và tuần tự hóa ngay, nhưng chỉ gửi đi sau khi toàn bộ middleware (gồm cả `AddAsterInbox<TDbContext>`) hoàn tất thành công. Gọi `Respond` 2 lần trong cùng một attempt sẽ ném `InvalidOperationException`.
- **Chống confused-deputy:** `ReplyTo` chỉ chấp nhận định dạng `^aster\.reply\.[0-9a-f]{32}$` (queue reply tạm thời do `RequestReplyCoordinator` tạo mỗi transport lúc startup).
- **Giới hạn chờ & Timeout:** Tối đa `10,000` request đồng thời trong RAM (`MessagingException("Too many pending requests.")`). Hết timeout ném `RequestTimeoutException` và **không** hủy/rollback công việc đang chạy bên consumer.
- **Fail-fast khi mất kết nối RabbitMQ:** Nếu cấu hình `AutomaticRecovery = false` trên `RabbitMqTransport` và broker mất kết nối, `GetResponse` lỗi ngay với `TransportUnavailableException` thay vì đợi hết timeout.

---

## Phần B: Stateful Sagas (`Aster.Messaging.Sagas`)

### 1. Cài đặt package

- **Dev / Test (InMemory):** chỉ cần `Aster.Messaging` (`AddAsterInMemorySagaStore`).
- **Production (EF Core + SQL Server):** cần thêm `Aster.Messaging.Persistence.EFCore` và `Aster.Messaging.Persistence.SqlServer` (đã có migration `20261130224344_AddSagaStates` tạo bảng `[messaging].[SagaStates]`).

### 2. Khai báo State, Messages và `ISagaHandler<TData, TMessage>`

```csharp
using Aster.Messaging;
using Aster.Messaging.Sagas;

namespace Orders.Sagas;

[AsterMessage("orders.submitted", 1)]
public sealed record OrderSubmitted(Guid OrderId);

[AsterMessage("orders.paid", 1)]
public sealed record OrderPaid(Guid OrderId);

[AsterMessage("orders.shipped", 1)]
public sealed record OrderShipped(Guid OrderId);

public sealed class OrderFulfillmentState
{
    public bool Paid { get; set; }
    public bool Shipped { get; set; }
}

public sealed class OrderFulfillmentSaga :
    ISagaHandler<OrderFulfillmentState, OrderSubmitted>,
    ISagaHandler<OrderFulfillmentState, OrderPaid>,
    ISagaHandler<OrderFulfillmentState, OrderShipped>
{
    public Task Handle(SagaContext<OrderFulfillmentState, OrderSubmitted> context)
    {
        context.TransitionTo("awaiting-payment");
        return Task.CompletedTask;
    }

    public Task Handle(SagaContext<OrderFulfillmentState, OrderPaid> context)
    {
        context.Data.Paid = true;
        context.TransitionTo("awaiting-shipment");
        return Task.CompletedTask;
    }

    public Task Handle(SagaContext<OrderFulfillmentState, OrderShipped> context)
    {
        context.Data.Shipped = true;
        context.Complete(); // Chuyển state sang SagaStates.Completed ("completed") và ghi CompletedAtUtc
        return Task.CompletedTask;
    }
}
```

### 3. Cấu hình Saga trong `Program.cs`

#### Lựa chọn 1: `InMemorySagaStore` (Dev / Test — mất dữ liệu khi tắt app)

```csharp
using Aster.Messaging;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.Hosting;
using Orders.Sagas;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddAsterInMemorySagaStore(o =>
{
    o.Sagas.Add(typeof(OrderFulfillmentSaga)); // Để trống = nhận mọi saga
});

builder.Services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<InMemoryTransport>("in-memory");

    messaging.AddSaga<OrderFulfillmentSaga, OrderFulfillmentState>(saga =>
    {
        saga.Name = "order-fulfillment"; // tùy chọn; mặc định kebab-case bỏ hậu tố "Saga"
        saga.Event<OrderSubmitted>(m => m.OrderId.ToString("N"))
            .StartsSaga();
        saga.Event<OrderPaid>(m => m.OrderId.ToString("N"))
            .InStates("awaiting-payment")
            .OnUnexpected(SagaUnexpectedEventBehavior.Fault);
        saga.Event<OrderShipped>(m => m.OrderId.ToString("N"))
            .InStates("awaiting-shipment")
            .OnUnexpected(SagaUnexpectedEventBehavior.Ignore);
    });
});
```

#### Lựa chọn 2: EF Core + SQL Server (`AddAsterSagaStore<TDbContext>`, khuyến nghị cho Production)

1. Trong `OrdersDbContext.OnModelCreating`, map bảng `SagaStates` (cùng Inbox/Outbox nếu dùng chung):
   ```csharp
   modelBuilder.ConfigureAsterOutboxEntities();
   modelBuilder.ConfigureAsterInboxEntities();
   modelBuilder.ConfigureAsterSagaEntities(); // schema "messaging", excludeFromMigrations: true
   ```
2. Đăng ký trong `Program.cs` (Worker Service hoặc host xử lý saga):
   ```csharp
   using Aster.Messaging;
   using Aster.Messaging.Persistence.EntityFrameworkCore;
   using Aster.Messaging.Persistence.SqlServer;
   using Aster.Messaging.Sagas;
   using Aster.Messaging.Transport.RabbitMQ;
   using Microsoft.EntityFrameworkCore;
   using Microsoft.Extensions.Hosting;
   using Orders.Sagas;

   var builder = Host.CreateApplicationBuilder(args);
   var sqlConn = builder.Configuration.GetConnectionString("Sql")
       ?? throw new InvalidOperationException("Missing ConnectionStrings:Sql.");
   var rabbitUri = builder.Configuration["RabbitMQ:Uri"]
       ?? throw new InvalidOperationException("Missing RabbitMQ:Uri.");

   builder.Services.AddSingleton(TimeProvider.System);
   builder.Services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(sqlConn));
   builder.Services.AddAsterSqlServerMessagingSchema(sqlConn);
   builder.Services.AddAsterSqlServerOutboxStore(sqlConn);

   // Đăng ký EF Core Saga Store và Inbox trên CÙNG OrdersDbContext để cập nhật Saga + Inbox chung 1 SQL transaction
   builder.Services.AddAsterSagaStore<OrdersDbContext>(o =>
   {
       o.Sagas.Add(typeof(OrderFulfillmentSaga));
   });
   builder.Services.AddAsterInbox<OrdersDbContext>(o =>
   {
       o.Consumers.Add(typeof(OrderFulfillmentSaga));
   });

   builder.Services.AddAsterMessaging(messaging =>
   {
       messaging.AddTransport<RabbitMqTransport>("rabbitmq", t => t.ConnectionString(rabbitUri));
       messaging.UseDefaultTransport("rabbitmq");

       messaging.AddSaga<OrderFulfillmentSaga, OrderFulfillmentState>(saga =>
       {
           saga.Name = "order-fulfillment";
           saga.Event<OrderSubmitted>(m => m.OrderId.ToString("N")).StartsSaga();
           saga.Event<OrderPaid>(m => m.OrderId.ToString("N")).InStates("awaiting-payment");
           saga.Event<OrderShipped>(m => m.OrderId.ToString("N")).InStates("awaiting-shipment");
       });
   });

   using var host = builder.Build();
   await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(host.Services); // áp dụng AddSagaStates migration
   await host.RunAsync();
   ```

> **Lưu ý:**
> - Endpoint của Saga tự động được gán tối thiểu `MaxAttempts = max(DefaultRetry.MaxAttempts, 5)` (nếu không cấu hình `Retry`/`RetryPolicy` riêng) để tự động thử lại khi gặp xung đột `SagaConcurrencyException` (`rowversion`).
> - Tên state phải khớp `^[a-z0-9]+([.-][a-z0-9]+)*$` (tối đa `128` ký tự) và không được trùng hằng số `SagaStates.Initial` (`"initial"`) hoặc `SagaStates.Completed` (`"completed"`).
> - Dữ liệu `TData` được serialize thành UTF-8 JSON tối đa **1 MiB** (`1,048,576` bytes); vượt quá sẽ ném `SagaDataTooLargeException` (`Permanent` → DLQ).
> - **`TenantId` chỉ là metadata consistency guard:** nếu message đến có `TenantId` khác với `SagaInstance.TenantId` lúc khởi tạo, saga ném `MessageRejectedException` (`EventId 3403`), **không** thay thế xác thực/phân quyền.
> - Nếu bật `MessagingCleanupOptions.CompletedSagaRetention`, các saga đã `Completed` quá hạn sẽ bị xóa — nếu một message `StartsSaga()` trùng `CorrelationId` đến muộn sau khi đã xóa, hệ thống sẽ tạo một saga mới.

---

## Phần C: Lỗi thường gặp lúc startup và cách đọc thông báo

| Thông báo lỗi / Cảnh báo | Nguyên nhân | Cách khắc phục |
|---|---|---|
| `UnsupportedTransportCapabilityException` khi dùng `AddRequestClient` với Kafka | `KafkaTransport` có `TemporaryEndpoints = false`. | Dùng RabbitMQ hoặc InMemory cho Request/Reply; với Kafka hãy dùng mô hình event/command bất đồng bộ hai chiều. |
| `MessagingConfigurationException: RequestClient<..., ...> DefaultTimeout must be between 1 second and 5 minutes` | `DefaultTimeout` < 1s hoặc > 5m. | Đặt trong khoảng `TimeSpan.FromSeconds(1)` đến `TimeSpan.FromMinutes(5)`. |
| `InvalidOperationException` khi khởi động saga (`ValidateSagaStoresAtStart`) | Không có `ISagaStore` nào `CanStore(TSaga)` trả về `true`, hoặc có >= 2 store cùng nhận một saga. | Đăng ký `AddAsterInMemorySagaStore` hoặc `AddAsterSagaStore<TDbContext>` với `o.Sagas.Add(typeof(TSaga))` đúng 1 lần. |
| `MessagingConfigurationException: Saga '...' is configured with AddAsterSagaStore<...>, but its inbox is configured on a different DbContext ('...')` | `AddAsterSagaStore` và `AddAsterInbox` đăng ký cùng 1 saga lên 2 `DbContext` khác nhau. | Chuyển cả hai về **cùng một** `TDbContext`. |
| `MessagingConfigurationException: DbContext '...' is configured for AddAsterSagaStore, but SagaStateEntity is not mapped.` | Quên gọi `modelBuilder.ConfigureAsterSagaEntities()` trong `OnModelCreating`. | Thêm `modelBuilder.ConfigureAsterSagaEntities()` vào `OnModelCreating` của `TDbContext`. |
| `MessagingConfigurationException: Saga '...' declares Event<...> without implementing ISagaHandler<...>` (hoặc ngược lại) | Tập `saga.Event<T>(...)` và tập interface `ISagaHandler<TData, T>` trên class saga không khớp 1-1. | Đồng bộ đủ cặp `ISagaHandler<TData, TMessage>` và `saga.Event<TMessage>(...)`, đồng thời có ít nhất 1 event gọi `.StartsSaga()`. |
| **Warning `EventId 3402`:** saga endpoint cấu hình `MaxAttempts = 1` | Tự cấu hình `Retry.MaxAttempts = 1` cho saga endpoint. | Bỏ override `MaxAttempts = 1` (để mặc định >= 5) nhằm tránh rớt DLQ khi xảy ra concurrency conflict (`rowversion`). |
| **Warning `EventId 3404`:** `EF Core saga store on DbContext '...' manages saga '...' without a matching AddAsterInbox registration...` | Dùng `AddAsterSagaStore<TDbContext>` nhưng chưa đưa saga vào `AddAsterInbox<TDbContext>`. | Bổ sung `o.Consumers.Add(typeof(TSaga))` trong `AddAsterInbox<TDbContext>`. |
