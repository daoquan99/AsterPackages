# 08 — Observability (OpenTelemetry) & Health Checks

ASTER phát distributed trace (`ActivitySource`) và metric (`Meter`) trực tiếp bằng các primitive chuẩn của .NET BCL (`System.Diagnostics`), và cung cấp 2 package mỏng để gắn vào OpenTelemetry SDK và ASP.NET Core Health Checks.

---

## 1. Cài đặt package

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.OpenTelemetry" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.HealthChecks" Version="1.0.0-rc.5" />

  <!-- Exporter cụ thể do app bạn chọn (ví dụ OTLP) -->
  <!-- <PackageReference Include="OpenTelemetry.Exporter.OpenTelemetryProtocol" Version="..." /> -->
</ItemGroup>
```

---

## 2. Cấu hình qua `appsettings.json` / `IOptions`

```json
{
  "AsterTelemetry": {
    "Enabled": true
  },
  "AsterHealth": {
    "DegradedPendingThreshold": 10000,
    "DegradedOldestPendingSeconds": 300,
    "UnhealthyDeadLetteredThreshold": 1000,
    "QueryTimeoutSeconds": 5
  }
}
```

---

## 3. Đăng ký trong `Program.cs` (Minimal API và Worker Service)

### Mẫu A: ASP.NET Core Minimal API (OpenTelemetry + Readiness endpoint `/health/ready`)

```csharp
using Aster.Messaging;
using Aster.Messaging.HealthChecks;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

var builder = WebApplication.CreateBuilder(args);

var telemetryEnabled = builder.Configuration.GetValue("AsterTelemetry:Enabled", true);
var healthSection = builder.Configuration.GetSection("AsterHealth");

builder.Services.AddAsterMessaging(messaging =>
{
    messaging.Telemetry.Enabled = telemetryEnabled;
    messaging.AddTransport<InMemoryTransport>("in-memory");
});

// Nếu có dùng SQL Server Outbox:
// builder.Services.AddAsterSqlServerOutboxStore(sqlConn);

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddAsterMessagingInstrumentation()
        .AddOtlpExporter())
    .WithMetrics(metrics => metrics
        .AddAsterMessagingInstrumentation()
        .AddOtlpExporter());

// Lưu ý: chỉ đăng ký làm READINESS check (tag "ready"), KHÔNG dùng làm liveness check
builder.Services.AddHealthChecks()
    .AddAsterMessaging(
        name: "aster-messaging",
        failureStatus: HealthStatus.Unhealthy,
        tags: ["ready"]);
    // Nếu có IOutboxAdmin (SQL Server store), nối thêm .AddAsterOutbox(...):
    /*
    .AddAsterOutbox(options =>
    {
        options.DegradedPendingThreshold = healthSection.GetValue("DegradedPendingThreshold", 10_000L);
        options.DegradedOldestPendingAge = TimeSpan.FromSeconds(healthSection.GetValue("DegradedOldestPendingSeconds", 300));
        options.UnhealthyDeadLetteredThreshold = healthSection.GetValue("UnhealthyDeadLetteredThreshold", long.MaxValue);
        options.QueryTimeout = TimeSpan.FromSeconds(healthSection.GetValue("QueryTimeoutSeconds", 5));
    }, name: "aster-outbox", tags: ["ready"]);
    */

var app = builder.Build();

app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready"),
});

app.MapHealthChecks("/health/live", new HealthCheckOptions
{
    Predicate = _ => false, // Liveness chỉ kiểm tra process sống, không check broker/SQL
});

app.Run();
```

### Mẫu B: Worker Service (`Host.CreateApplicationBuilder`)

Trong Worker Service không mở cổng HTTP ASP.NET Core, bạn vẫn dùng `AddOpenTelemetry()` y hệt, và có thể resolve `HealthCheckService` định kỳ hoặc xuất sang hệ thống probe riêng:

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddAsterMessaging(messaging =>
{
    messaging.Telemetry.Enabled = builder.Configuration.GetValue("AsterTelemetry:Enabled", true);
    messaging.AddTransport<InMemoryTransport>("in-memory");
});

builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddAsterMessagingInstrumentation())
    .WithMetrics(m => m.AddAsterMessagingInstrumentation());

builder.Services.AddHealthChecks()
    .AddAsterMessaging(tags: ["ready"]);

builder.Services.AddHostedService<WorkerHealthMonitor>();

using var host = builder.Build();
await host.RunAsync();

public sealed class WorkerHealthMonitor(
    HealthCheckService healthChecks,
    ILogger<WorkerHealthMonitor> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var report = await healthChecks.CheckHealthAsync(r => r.Tags.Contains("ready"), stoppingToken);
            logger.LogInformation("Readiness status: {Status}", report.Status);
            await Task.Delay(TimeSpan.FromSeconds(30), stoppingToken);
        }
    }
}
```

---

## 4. Chi tiết OpenTelemetry (`Aster.Messaging.OpenTelemetry`)

`AddAsterMessagingInstrumentation()` tự đăng ký hai nguồn chuẩn trên `AsterTelemetry`:
- `AsterTelemetry.MessagingSourceName` = `"Aster.Messaging"`
- `AsterTelemetry.PersistenceSourceName` = `"Aster.Messaging.Persistence"`

Để tắt toàn bộ phát span/metric ở runtime, đặt `messaging.Telemetry.Enabled = false` trong `AddAsterMessaging`.

### Danh sách Spans

| Tên Span | `ActivityKind` | Nguồn | Ghi chú |
|---|---|---|---|
| `publish {contract}` | `Producer` | `Aster.Messaging` | Gắn span hiện tại thành `TraceParent` của envelope đi |
| `send {endpoint}` | `Producer` | `Aster.Messaging` | Gắn span hiện tại thành `TraceParent` của envelope đi |
| `process {endpoint}` | `Consumer` | `Aster.Messaging` | Parse parent từ `TraceParent` / `tracestate`; thêm `ActivityEvent("aster.retry")` mỗi lần retry tức thì |
| `outbox dispatch {transport}` | `Producer` | `Aster.Messaging.Persistence` | Nối `ActivityLink` ngược về `OutboxMessage.TraceParent` |
| `request {endpoint}` | `Client` | `Aster.Messaging` | Phát bởi `IRequestClient<,>.GetResponse` |
| `saga {sagaName}` | `Internal` | `Aster.Messaging` | Phát bên trong saga invoker |

### Danh sách Metrics

| Instrument | Kiểu | Đơn vị | Nguồn |
|---|---|---|---|
| `messaging.client.sent.messages` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `messaging.client.consumed.messages` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `messaging.client.operation.duration` | `Histogram<double>` | `s` | `Aster.Messaging` |
| `messaging.process.duration` | `Histogram<double>` | `s` | `Aster.Messaging` |
| `aster.messaging.consume.retries` | `Counter<long>` | `{retry}` | `Aster.Messaging` |
| `aster.messaging.redeliveries` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.dead_letters` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.request.late_responses` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.request.reply_failures` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.saga.transitions` | `Counter<long>` | `{transition}` | `Aster.Messaging` |
| `aster.messaging.inbox.duplicates` | `Counter<long>` | `{message}` | `Aster.Messaging.Persistence` |
| `aster.messaging.outbox.dispatched` | `Counter<long>` | `{delivery}` | `Aster.Messaging.Persistence` |
| `aster.messaging.outbox.pending` | `ObservableGauge<long>` | `{delivery}` | `Aster.Messaging.Persistence` *(đọc snapshot cache)* |
| `aster.messaging.outbox.oldest_pending_age` | `ObservableGauge<double>` | `s` | `Aster.Messaging.Persistence` *(đọc snapshot cache)* |
| `aster.messaging.cleanup.deleted` | `Counter<long>` | `{row}` | `Aster.Messaging.Persistence` |

### Quy tắc bảo mật & Bounded Cardinality

- **Không bao giờ ghi vào span/metric:** payload message, user headers, `TenantId`, `PartitionKey`, connection string/URI, mật khẩu hoặc `Exception.Message`.
- `error.type` trên metric chỉ nhận `FullName` (cắt tối đa 256 ký tự) nếu thuộc `System.*`, `Microsoft.*`, `Aster.*`, hoặc assembly chứa consumer đã đăng ký; các kiểu khác quy về `"_OTHER"`.
- Giá trị tag metric không có trong topology/allow-list được gom về `"_unknown"`, `"_other"`, hoặc `"aster.reply"` để tránh bùng nổ cardinality trên Prometheus/OTel.
- `tracestate` dài quá 512 ký tự bị bỏ qua; W3C `baggage` không được đọc hay ghi.

---

## 5. Chi tiết Health Checks (`Aster.Messaging.HealthChecks`)

> **Readiness vs Liveness:** Chỉ gắn `AddAsterMessaging` và `AddAsterOutbox` vào **readiness probe**. Khi broker hoặc SQL tạm mất kết nối hoặc outbox tồn đọng, readiness chuyển `Degraded`/`Unhealthy` để load balancer ngừng đẩy traffic mới tới pod thay vì kích hoạt liveness làm container restart vòng lặp.

### `AddAsterMessaging` (`O(1)`, không phát sinh network I/O)

- Khi bus chưa start: trả về `failureStatus` với mô tả `"bus-not-started"`.
- Khi đã start: tổng hợp trạng thái xấu nhất của `IMessageBusState.GetTransportHealth(name)` trên tất cả transport (`Healthy < Degraded < Unhealthy`):
  - **InMemory:** `healthy`, `transport-not-started`, `transport-stopped`.
  - **RabbitMQ:** `healthy`, `transport-recovering` (`Degraded`), `reply-endpoint-detached` (`Degraded`), `transport-not-started` / `transport-faulted` / `transport-stopped` (`Unhealthy`).
  - **Kafka:** `healthy`, `connecting` / `broker-degraded` / `metadata-stale` (`Degraded`), `not-started` / `stopped` / `dead-letter-blocked` / `broker-fatal-error` / `consumer-fatal-error` (`Unhealthy`).

### `AddAsterOutbox` (`AsterOutboxHealthCheckOptions`)

1. Nếu cùng process có `OutboxDispatcher` đang bật `StatisticsInterval > TimeSpan.Zero`, health check đọc snapshot cached trong RAM (hợp lệ trong `2 × StatisticsInterval`), **không** query SQL mỗi lần probe.
2. Nếu không (ví dụ API host tách khỏi Worker), health check gọi `IOutboxAdmin.GetStatistics(ct)` với giới hạn `QueryTimeout` (mặc định `5s`).
3. Ngưỡng đánh giá mặc định:
   - `DeadLettered >= UnhealthyDeadLetteredThreshold` (mặc định `long.MaxValue` — tức không báo Unhealthy chỉ vì có DLQ trừ khi bạn cấu hình ngưỡng) → `Unhealthy` (`"outbox-dead-lettered-threshold-exceeded"`).
   - `Pending >= DegradedPendingThreshold` (mặc định `10_000`) hoặc `OldestPendingAge >= DegradedOldestPendingAge` (mặc định `5 phút`) → `Degraded` (`"outbox-backlog-degraded"`).
   - Bình thường → `Healthy` (`"outbox-healthy"`), kèm `data`: `pending`, `leased`, `dead_lettered`, `oldest_pending_age_seconds`.

---

## 6. Lỗi thường gặp lúc startup và vận hành

| Triệu chứng / Lỗi | Nguyên nhân | Cách khắc phục |
|---|---|---|
| `ArgumentOutOfRangeException: AsterOutboxHealthCheckOptions.DegradedPendingThreshold must be at least 1.` (hoặc `DegradedOldestPendingAge`, `UnhealthyDeadLetteredThreshold`, `QueryTimeout` <= 0) | Truyền giá trị `<= 0` vào `AddAsterOutbox(...)`. | Đảm bảo mọi ngưỡng >= 1 và các `TimeSpan` > `TimeSpan.Zero`. |
| `ArgumentException: Value cannot be null or whitespace.` trên `name` | Truyền `name: ""` vào `AddAsterMessaging` hoặc `AddAsterOutbox`. | Dùng tên mặc định (`"aster-messaging"`, `"aster-outbox"`) hoặc chuỗi khác rỗng. |
| Health check `aster-outbox` trả `Unhealthy` (`"outbox-statistics-unavailable"`) | Thiếu `AddAsterSqlServerOutboxStore` (không có `IOutboxAdmin`), hoặc SQL Server không truy cập được / timeout vượt `QueryTimeout`. | Đăng ký `AddAsterSqlServerOutboxStore(...)` hoặc tăng `QueryTimeout` hợp lý và kiểm tra kết nối SQL. |
| Không thấy trace/metric của ASTER trên OpenTelemetry | Quên gọi `.AddAsterMessagingInstrumentation()` trên cả `WithTracing` và `WithMetrics`, hoặc `messaging.Telemetry.Enabled = false`. | Kiểm tra lại `AddAsterMessagingInstrumentation()` ở cả 2 builder và cấu hình `Enabled`. |
