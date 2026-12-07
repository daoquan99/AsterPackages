# 03 — Mediator (`Aster.Mediator`)

`Aster.Mediator` cung cấp cơ chế điều phối **in-process** (Request/Response, Notification tuần tự hoặc song song, và Pipeline Behavior) tích hợp sẵn với `Microsoft.Extensions.DependencyInjection`. Khi ghép với `Aster.Mediator.SourceGenerator`, việc quét handler và tạo dispatcher diễn ra lúc compile-time, không cần `Assembly.GetTypes()` hay reflection lúc khởi động.

---

## 1. Cài đặt package

```xml
<ItemGroup>
  <PackageReference Include="Aster.Mediator" Version="1.0.0-rc.4" />
  <!-- Khuyến nghị thêm Source Generator (chỉ dùng lúc build, không đóng gói thành runtime dependency) -->
  <PackageReference Include="Aster.Mediator.SourceGenerator" Version="1.0.0-rc.4" PrivateAssets="all" />
</ItemGroup>
```

> **Yêu cầu toolchain cho Source Generator:** Roslyn `4.14+` (`.NET SDK 9.0.300+` hoặc Visual Studio `17.14+`).

---

## 2. Các contract chính

| Thành phần | Mục đích | Interface / Kiểu |
|---|---|---|
| Request có kết quả trả về | Command / Query trả `TResponse` | `IRequest<TResponse>` + `IRequestHandler<TRequest, TResponse>` |
| Request không trả dữ liệu | Command trả `Unit` (`Unit.Task` / `Unit.Value`) | `IRequest` + `IRequestHandler<TRequest>` |
| Notification (fan-out in-process) | Một hoặc nhiều handler cùng xử lý | `INotification` + `INotificationHandler<TNotification>` |
| Pipeline behavior | Middleware bọc quanh `IRequestHandler` | `IPipelineBehavior<TRequest, TResponse>` + `RequestHandlerDelegate<TResponse>` |
| Giao diện gửi / phát | Gửi request (`ISender`), phát notification (`IPublisher`), hoặc cả hai (`IMediator`) | `ISender`, `IPublisher`, `IMediator` |

---

## 3. Khai báo Request, Notification, Handler và Behavior

```csharp
using System.Diagnostics;
using Aster.Mediator;
using Microsoft.Extensions.Logging;

namespace Orders.Application;

// 1. Request có kết quả trả về
public sealed record CreateOrderCommand(Guid CustomerId, decimal TotalAmount) : IRequest<Guid>;

public sealed class CreateOrderHandler(ILogger<CreateOrderHandler> logger)
    : IRequestHandler<CreateOrderCommand, Guid>
{
    public Task<Guid> Handle(CreateOrderCommand request, CancellationToken ct)
    {
        var orderId = Guid.CreateVersion7();
        logger.LogInformation("Created order {OrderId} with total {TotalAmount}", orderId, request.TotalAmount);
        return Task.FromResult(orderId);
    }
}

// 2. Request không trả về giá trị nghiệp vụ (dùng Unit.Task)
public sealed record ConfirmOrderCommand(Guid OrderId) : IRequest;

public sealed class ConfirmOrderHandler : IRequestHandler<ConfirmOrderCommand>
{
    public Task<Unit> Handle(ConfirmOrderCommand request, CancellationToken ct)
    {
        return Unit.Task;
    }
}

// 3. Notification (có thể có 0, 1 hoặc nhiều handler)
public sealed record OrderCreatedNotification(Guid OrderId) : INotification;

public sealed class AuditOrderCreatedHandler(ILogger<AuditOrderCreatedHandler> logger)
    : INotificationHandler<OrderCreatedNotification>
{
    public Task Handle(OrderCreatedNotification notification, CancellationToken ct)
    {
        logger.LogInformation("Audited order {OrderId}", notification.OrderId);
        return Task.CompletedTask;
    }
}

public sealed class MetricsOrderCreatedHandler : INotificationHandler<OrderCreatedNotification>
{
    public Task Handle(OrderCreatedNotification notification, CancellationToken ct) =>
        Task.CompletedTask;
}

// 4. Open generic Pipeline Behavior (chú ý next() không nhận tham số)
public sealed class TimingBehavior<TRequest, TResponse>(ILogger<TimingBehavior<TRequest, TResponse>> logger)
    : IPipelineBehavior<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    public async Task<TResponse> Handle(
        TRequest request,
        RequestHandlerDelegate<TResponse> next,
        CancellationToken ct)
    {
        var started = Stopwatch.GetTimestamp();
        var response = await next();
        var elapsed = Stopwatch.GetElapsedTime(started);
        logger.LogInformation("Handled {RequestName} in {ElapsedMs:F2} ms", typeof(TRequest).Name, elapsed.TotalMilliseconds);
        return response;
    }
}
```

---

## 4. Cấu hình qua `appsettings.json` / `IOptions` và đăng ký DI trong `Program.cs`

Bạn có thể đọc tùy chọn (ví dụ `NotificationPublishStrategy`) từ `appsettings.json` thông qua `IConfiguration` và `IOptions<T>`:

```json
{
  "Mediator": {
    "PublishStrategy": "Sequential"
  }
}
```

```csharp
public sealed class MediatorFeatureOptions
{
    public NotificationPublishStrategy PublishStrategy { get; set; } = NotificationPublishStrategy.Sequential;
}
```

### Cách A: Trong ASP.NET Core Minimal API

Mỗi HTTP request đã có sẵn một `IServiceScope`, nên endpoint delegate có thể inject trực tiếp `ISender` và `IPublisher` (mặc định `MediatorLifetime = ServiceLifetime.Scoped`):

```csharp
using Aster.Mediator;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Orders.Application;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<MediatorFeatureOptions>(
    builder.Configuration.GetSection("Mediator"));

var publishStrategy = builder.Configuration
    .GetSection("Mediator")
    .Get<MediatorFeatureOptions>()?.PublishStrategy ?? NotificationPublishStrategy.Sequential;

builder.Services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<CreateOrderHandler>();
    options.MediatorLifetime = ServiceLifetime.Scoped;       // Scoped (mặc định) hoặc Transient
    options.HandlerLifetime = ServiceLifetime.Transient;     // Transient (mặc định), Scoped hoặc Singleton
    options.NotificationPublishStrategy = publishStrategy;   // Sequential (mặc định) hoặc Parallel
    options.UseGeneratedRegistrations = true;                // Mặc định true: ưu tiên module từ Source Generator
    options.AddOpenBehavior(typeof(TimingBehavior<,>));      // Outermost đầu tiên -> vào trong dần
});

var app = builder.Build();

app.MapPost("/orders", async (
    CreateOrderRequest body,
    ISender sender,
    IPublisher publisher,
    CancellationToken ct) =>
{
    var orderId = await sender.Send(new CreateOrderCommand(body.CustomerId, body.TotalAmount), ct);
    await sender.Send(new ConfirmOrderCommand(orderId), ct);
    await publisher.Publish(new OrderCreatedNotification(orderId), ct);
    return Results.Created($"/orders/{orderId}", new { orderId });
});

app.Run();

public sealed record CreateOrderRequest(Guid CustomerId, decimal TotalAmount);
```

### Cách B: Trong Worker Service (`BackgroundService`)

`BackgroundService` có vòng đời **Singleton**. Vì `MediatorLifetime` mặc định là `Scoped` (và `HandlerLifetime` thường dùng dịch vụ `Scoped` như EF Core `DbContext`), **không** inject `ISender` / `IMediator` / `IPublisher` trực tiếp vào constructor của `BackgroundService`. Hãy inject `IServiceScopeFactory` và tạo scope cho mỗi lượt xử lý:

```csharp
using Aster.Mediator;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Orders.Application;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.Configure<MediatorFeatureOptions>(
    builder.Configuration.GetSection("Mediator"));

var publishStrategy = builder.Configuration
    .GetSection("Mediator")
    .Get<MediatorFeatureOptions>()?.PublishStrategy ?? NotificationPublishStrategy.Sequential;

builder.Services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<CreateOrderHandler>();
    options.NotificationPublishStrategy = publishStrategy;
    options.AddOpenBehavior(typeof(TimingBehavior<,>));
});

builder.Services.AddHostedService<OrderBatchWorker>();

using var host = builder.Build();
await host.RunAsync();

public sealed class OrderBatchWorker(
    IServiceScopeFactory scopeFactory,
    IOptions<MediatorFeatureOptions> featureOptions) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var _ = featureOptions.Value.PublishStrategy;

        while (!stoppingToken.IsCancellationRequested)
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var mediator = scope.ServiceProvider.GetRequiredService<IMediator>();

            var orderId = await mediator.Send(
                new CreateOrderCommand(Guid.NewGuid(), 125m),
                stoppingToken);

            await mediator.Publish(new OrderCreatedNotification(orderId), stoppingToken);
            await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
        }
    }
}
```

---

## 5. Quy tắc Lifetime, Notification và Source Generator

### Quy tắc DI Lifetime

- `MediatorLifetime` mặc định là `ServiceLifetime.Scoped` và chỉ chấp nhận `Scoped` hoặc `Transient`. Đặt `ServiceLifetime.Singleton` sẽ ném `ArgumentException`.
- Nếu đổi `MediatorLifetime = ServiceLifetime.Transient`, **tuyệt đối không** inject `IMediator` / `ISender` / `IPublisher` vào service Singleton (tránh lỗi captive dependency khiến handler bị giữ ở root container và không resolve được `DbContext` scoped).
- Chỉ các handler được quét qua `RegisterServicesFromAssembly*` (hoặc sinh từ `Aster.Mediator.SourceGenerator`) mới được điều phối; handler đăng ký tay trực tiếp vào `IServiceCollection` bên ngoài `AddAsterMediator` sẽ không được gọi.
- Open generic handler (ví dụ `MyHandler<T> : IRequestHandler<MyReq<T>, int>`) bị bỏ qua ở v1.

### Chiến lược Notification (`NotificationPublishStrategy`)

- **`Sequential` (mặc định):** Gọi từng handler theo thứ tự `Type.FullName` (ordinal), dừng ngay nếu một handler ném ngoại lệ.
- **`Parallel`:** Gọi đồng thời tất cả handler khớp kiểu runtime (hỗ trợ polymorphic dispatch) và gom mọi lỗi thành `AggregateException`.
- Nếu một lớp implement nhiều `INotificationHandler<T>` cho cùng cây kế thừa, `Publish` chọn interface cụ thể nhất (most specific); nếu mơ hồ không có một interface thắng duy nhất, `Publish` ném `InvalidOperationException`.

### `Aster.Mediator.SourceGenerator` và Diagnostics (`ASTER1xxx`)

Khi cài `Aster.Mediator.SourceGenerator`, trình biên dịch sinh `AsterMediator.g.cs` chứa `[assembly: AsterGeneratedMediatorModuleAttribute(...)]` với `ContractVersion = 1`. Khi `UseGeneratedRegistrations = true` (mặc định), `AddAsterMediator` dùng thẳng module sinh sẵn và bỏ qua reflection scan.

> **Lưu ý:** Nếu trong cùng assembly có handler do **một source generator khác** sinh ra, hãy đặt `options.UseGeneratedRegistrations = false` vì Roslyn generator không nhìn thấy code do generator đồng cấp tạo.

| Diagnostic | Mức độ | Ý nghĩa |
|---|---|---|
| `ASTER1001` | Error | Có từ 2 handler trở lên cho cùng cặp `(TRequest, TResponse)` trong một assembly. |
| `ASTER1002` | Info | Handler không truy cập được từ code sinh sẵn (`private`/`protected` nested, `file`-local, hoặc type argument không public/internal) ⇒ assembly đó tự fallback về reflection scan. |
| `ASTER1003` | Warning | Open generic handler bị bỏ qua (khớp hành vi runtime). |
| `ASTER1004` | Warning | Có tham chiếu `Aster.Mediator.SourceGenerator` nhưng thiếu tham chiếu tương thích tới `Aster.Mediator`. |

---

## 6. Lỗi thường gặp lúc startup và cách đọc thông báo

| Thông báo lỗi | Nguyên nhân | Cách sửa |
|---|---|---|
| `ArgumentException: MediatorLifetime cannot be Singleton because handlers and behaviors may depend on scoped services. Use Scoped or Transient.` | Cấu hình `options.MediatorLifetime = ServiceLifetime.Singleton`. | Đổi về `ServiceLifetime.Scoped` (khuyến nghị) hoặc `Transient`. |
| `InvalidOperationException: Aster.Mediator has already been registered in this IServiceCollection.` | Gọi `AddAsterMediator(...)` nhiều hơn một lần trên cùng `IServiceCollection`. | Gom tất cả `RegisterServicesFromAssembly*` và behavior vào **một** lời gọi `AddAsterMediator`. |
| `InvalidOperationException: Multiple request handlers registered for request '...' (response '...'): '...' and '...'.` (hoặc compile error `ASTER1001`) | Có 2 lớp cùng implement `IRequestHandler<TRequest, TResponse>` cho cùng cặp request/response. | Mỗi cặp `(TRequest, TResponse)` chỉ được có đúng 1 handler; tách thành request riêng hoặc bỏ handler thừa. |
| `ArgumentException: Type '...' has generic type parameters that cannot be inferred from IPipelineBehavior<TRequest, TResponse>.` | Gọi `AddOpenBehavior(typeof(MyBehavior<,,>))` có tham số generic thừa không nằm trong `IPipelineBehavior<TRequest, TResponse>`. | Chỉ giữ tối đa 2 tham số generic ánh xạ trực tiếp từ `TRequest` và `TResponse`, hoặc dùng `AddBehavior<ClosedBehavior>()`. |
| `InvalidOperationException` khi `Send`/`Publish`: không tìm thấy handler | Quên gọi `RegisterServicesFromAssemblyContaining<T>()` cho assembly chứa handler, hoặc handler bị `abstract`/open-generic. | Bổ sung assembly chứa handler vào `AddAsterMediator`. |
